/* Copyright (c) 2026 VillageSQL Contributors
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU General Public License
 * as published by the Free Software Foundation; either version 2
 * of the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program; if not, see <https://www.gnu.org/licenses/>.
 */

#include "villagesql/veb/sql_extension_update_precheck.h"

#include <algorithm>
#include <cstdio>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>

#include "villagesql/schema/descriptor/type_context.h"
#include "villagesql/schema/victionary_client.h"
#include "villagesql/types/type_function.h"
#include "villagesql/veb/validate.h"
#include "villagesql/veb/veb_file.h"

namespace villagesql {
namespace veb {

namespace {

UpdatePreCheckResult fail(std::string message) {
  UpdatePreCheckResult r;
  r.ok = false;
  r.error_message = std::move(message);
  return r;
}

UpdatePreCheckResult ok() {
  UpdatePreCheckResult r;
  r.ok = true;
  return r;
}

// Storage length of a type in the target version, harvested from the loaded
// registration. Mirrors the length fields of CurrentTypeSnapshot.
struct TargetTypeLength {
  int64_t persisted_length{0};
  int64_t max_persisted_length{0};
  bool variable_length{false};
};

// Reject if a type retained across the update changes its storage length.
// Every existing column of the type has a backing field whose length was
// fixed at CREATE TABLE (persisted_length for a fixed-length type,
// max_persisted_length for a variable-length one). Opening the table
// requires that length to still match the type, so the update must keep:
//   - the length kind (fixed vs. variable),
//   - persisted_length, for a fixed-length type,
//   - max_persisted_length, for a variable-length type. A grow is rejected
//     as well as a shrink. Either one leaves existing columns mismatched.
//
// `current` is the state of the extension as installed today. The
// `target_lengths` map is built from the new version's VEB that we're being
// asked to update to.
UpdatePreCheckResult check_retained_types_storage_length(
    const UpdatePreCheckInput &current,
    const std::unordered_map<std::string, TargetTypeLength> &target_lengths) {
  for (const auto &c : current.current_types) {
    auto it = target_lengths.find(c.type_name);
    if (it == target_lengths.end()) continue;  // dropped
    const TargetTypeLength &t = it->second;
    char buf[512];
    if (t.variable_length != c.variable_length) {
      std::snprintf(
          buf, sizeof(buf),
          "Cannot update extension '%s': type '%s' changed from %s to %s. "
          "Existing stored data would be corrupted.",
          current.extension_name.c_str(), c.type_name.c_str(),
          c.variable_length ? "variable-length" : "fixed-length",
          t.variable_length ? "variable-length" : "fixed-length");
      return fail(buf);
    }
    if (!c.variable_length && t.persisted_length != c.persisted_length) {
      std::snprintf(
          buf, sizeof(buf),
          "Cannot update extension '%s': type '%s' persisted_length changed "
          "from %lld to %lld. Existing stored data would be corrupted.",
          current.extension_name.c_str(), c.type_name.c_str(),
          static_cast<long long>(c.persisted_length),
          static_cast<long long>(t.persisted_length));
      return fail(buf);
    }
    if (c.variable_length && t.max_persisted_length != c.max_persisted_length) {
      std::snprintf(
          buf, sizeof(buf),
          "Cannot update extension '%s': variable-length type '%s' "
          "max_persisted_length changed from %lld to %lld. Existing "
          "columns of this type would no longer match their stored length.",
          current.extension_name.c_str(), c.type_name.c_str(),
          static_cast<long long>(c.max_persisted_length),
          static_cast<long long>(t.max_persisted_length));
      return fail(buf);
    }
  }
  return ok();
}

// Reject if a type retained across the update turns binary_primary on or off.
// The flag decides what a value in the binary charset means on input (a
// parameter bound as bytes, a _binary string, a dump written with --hex-blob)
// and which form clients get, so flipping it changes what existing
// applications and dumps mean for the type.
//
// `target_binary_primary` maps each type name declared by the new version's
// VEB to its binary_primary.
UpdatePreCheckResult check_retained_types_binary_primary(
    const UpdatePreCheckInput &current,
    const std::unordered_map<std::string, bool> &target_binary_primary) {
  for (const auto &c : current.current_types) {
    auto it = target_binary_primary.find(c.type_name);
    if (it == target_binary_primary.end()) continue;  // dropped
    if (it->second == c.binary_primary) continue;
    char buf[512];
    std::snprintf(buf, sizeof(buf),
                  "Cannot update extension '%s': type '%s' %s binary_primary. "
                  "Values in the binary charset and the form clients get "
                  "would change meaning.",
                  current.extension_name.c_str(), c.type_name.c_str(),
                  it->second ? "turns on" : "turns off");
    return fail(buf);
  }
  return ok();
}

// Reject if a type present in the current registration is absent from the
// target registration AND still has dependent columns or SP params.
//
// `current` is the state of the extension as installed today (and the
// dependent columns / SP params already on disk that reference its types).
// `target_type_names` is the set of type names declared by the new
// version's VEB.
UpdatePreCheckResult check_dropped_types_have_no_dependents(
    const UpdatePreCheckInput &current,
    const std::unordered_set<std::string> &target_type_names) {
  for (const auto &col : current.dependent_columns) {
    if (target_type_names.contains(col.type_name)) continue;
    char buf[512];
    std::snprintf(buf, sizeof(buf),
                  "Cannot update extension '%s': type '%s' is being dropped "
                  "but column %s.%s.%s depends on it",
                  current.extension_name.c_str(), col.type_name.c_str(),
                  col.db_name.c_str(), col.table_name.c_str(),
                  col.column_name.c_str());
    return fail(buf);
  }
  for (const auto &sp : current.dependent_sp_params) {
    if (target_type_names.contains(sp.type_name)) continue;
    char buf[512];
    std::snprintf(buf, sizeof(buf),
                  "Cannot update extension '%s': type '%s' is being dropped "
                  "but stored procedure parameter %s.%s.%s depends on it",
                  current.extension_name.c_str(), sp.type_name.c_str(),
                  sp.db_name.c_str(), sp.sp_name.c_str(),
                  sp.param_name.c_str());
    return fail(buf);
  }
  return ok();
}

// Reject if the type parameters of an existing column or stored routine
// parameter of a retained type break the text rule of the target's protocol.
// They would fail to load once the target is applied.
UpdatePreCheckResult check_type_parameter_text(
    const UpdatePreCheckInput &current,
    const std::vector<TypeDescriptor> &target_types) {
  auto find_target = [&](const std::string &type_name) {
    return std::ranges::find_if(target_types, [&](const auto &td) {
      return td.type_name() == type_name;
    });
  };
  char buf[1024];
  for (const auto &col : current.dependent_columns) {
    if (col.type_parameters.empty()) continue;
    const auto it = find_target(col.type_name);
    if (it == target_types.end()) continue;  // dropped
    const TypeParameters params =
        TypeParameters::from_raw(col.type_parameters, it->extension_protocol());
    if (!params.has_error()) continue;
    std::snprintf(buf, sizeof(buf),
                  "Cannot update extension '%s': type '%s' rejects the "
                  "parameters of column %s.%s.%s: %s",
                  current.extension_name.c_str(), col.type_name.c_str(),
                  col.db_name.c_str(), col.table_name.c_str(),
                  col.column_name.c_str(), params.validation_error().c_str());
    return fail(buf);
  }
  for (const auto &sp : current.dependent_sp_params) {
    if (sp.type_parameters.empty()) continue;
    const auto it = find_target(sp.type_name);
    if (it == target_types.end()) continue;  // dropped
    const TypeParameters params =
        TypeParameters::from_raw(sp.type_parameters, it->extension_protocol());
    if (!params.has_error()) continue;
    std::snprintf(buf, sizeof(buf),
                  "Cannot update extension '%s': type '%s' rejects the "
                  "parameters of stored procedure parameter %s.%s.%s: %s",
                  current.extension_name.c_str(), sp.type_name.c_str(),
                  sp.db_name.c_str(), sp.sp_name.c_str(), sp.param_name.c_str(),
                  params.validation_error().c_str());
    return fail(buf);
  }
  return ok();
}

// Reject if the target's resolve_params rejects the type parameters of an
// existing column of a retained type, or resolves them to another storage
// length for a fixed-length type. A parameterized fixed-length type takes each
// column's length from resolve_params, so the target can change it without
// changing any descriptor field that check_retained_types_storage_length()
// compares. This runs the target's resolve_params, so it must run while the
// target is loaded.
UpdatePreCheckResult check_column_type_parameters(
    const UpdatePreCheckInput &current,
    const std::vector<TypeDescriptor> &target_types) {
  for (const auto &col : current.dependent_columns) {
    if (col.type_parameters.empty()) continue;
    const auto it = std::ranges::find_if(target_types, [&](const auto &td) {
      return td.type_name() == col.type_name;
    });
    if (it == target_types.end()) continue;  // dropped
    char buf[1024];
    if (!it->resolve_params_fn().has_value()) {
      std::snprintf(buf, sizeof(buf),
                    "Cannot update extension '%s': type '%s' no longer takes "
                    "parameters, but column %s.%s.%s has '%s'",
                    current.extension_name.c_str(), col.type_name.c_str(),
                    col.db_name.c_str(), col.table_name.c_str(),
                    col.column_name.c_str(), col.type_parameters.c_str());
      return fail(buf);
    }
    ResolvedTypeParams resolved{};
    char error_msg[VEF_MAX_ERROR_LEN] = {0};
    if (it->resolve_params_fn()->invoke(col.type_parameters, &resolved,
                                        error_msg)) {
      std::snprintf(buf, sizeof(buf),
                    "Cannot update extension '%s': type '%s' rejects the "
                    "parameters of column %s.%s.%s: %s",
                    current.extension_name.c_str(), col.type_name.c_str(),
                    col.db_name.c_str(), col.table_name.c_str(),
                    col.column_name.c_str(), error_msg);
      return fail(buf);
    }
    if (col.resolved_persisted_length > 0 && !it->is_variable_length() &&
        resolved.persisted_length != col.resolved_persisted_length) {
      std::snprintf(buf, sizeof(buf),
                    "Cannot update extension '%s': type '%s' resolves the "
                    "parameters of column %s.%s.%s to %lld bytes instead of "
                    "%lld. Existing stored data would be corrupted.",
                    current.extension_name.c_str(), col.type_name.c_str(),
                    col.db_name.c_str(), col.table_name.c_str(),
                    col.column_name.c_str(),
                    static_cast<long long>(resolved.persisted_length),
                    static_cast<long long>(col.resolved_persisted_length));
      return fail(buf);
    }
  }
  return ok();
}

// Reject if an index type or index profile present in the current
// registration is absent from the target registration AND a custom index
// still uses it. The apply moves the index rows to the target version, which
// would then not define them.
UpdatePreCheckResult check_dropped_index_types_have_no_dependents(
    const UpdatePreCheckInput &current,
    const std::unordered_set<std::string> &target_index_type_names,
    const std::unordered_set<std::string> &target_profile_names) {
  for (const auto &idx : current.dependent_indexes) {
    if (target_index_type_names.contains(idx.index_type_name)) continue;
    char buf[512];
    std::snprintf(buf, sizeof(buf),
                  "Cannot update extension '%s': index type '%s' is being "
                  "dropped but index %s.%s.%s depends on it",
                  current.extension_name.c_str(), idx.index_type_name.c_str(),
                  idx.db_name.c_str(), idx.table_name.c_str(),
                  idx.index_name.c_str());
    return fail(buf);
  }
  for (const auto &kp : current.dependent_index_profiles) {
    if (target_profile_names.contains(kp.profile_name)) continue;
    char buf[512];
    std::snprintf(buf, sizeof(buf),
                  "Cannot update extension '%s': index profile '%s' is being "
                  "dropped but index %s.%s.%s depends on it",
                  current.extension_name.c_str(), kp.profile_name.c_str(),
                  kp.db_name.c_str(), kp.table_name.c_str(),
                  kp.index_name.c_str());
    return fail(buf);
  }
  return ok();
}

}  // namespace

UpdatePreCheckResult RunUpdatePreCheck(const UpdatePreCheckInput &input) {
  // Load the target .so for inspection only -- no capability populate. The
  // pure raw loader does exactly: dlopen + lookup symbols + vef_register +
  // protocol validation. We harvest target types from the returned
  // registration, then immediately unload.
  ExtensionRegistration target;
  std::string load_error;
  if (open_vef_extension(input.target_so_path,
                         static_cast<vef_protocol_t>(input.server_protocol),
                         target, load_error)) {
    return fail(std::string("Cannot update extension '") +
                input.extension_name + "': failed to load target .so at " +
                input.target_so_path + ": " + load_error);
  }

  // Harvest target-side type metadata from the loaded registration. We don't
  // hold pointers into the registration past the unload call below.
  //
  // max_persisted_length and variable_length sit past the end of older
  // vef_type_desc_t layouts, so read them only when both the type and the
  // negotiated protocol are new enough. The same check applies to registration
  // (see validate.cc).
  std::unordered_map<std::string, TargetTypeLength> target_lengths;
  std::unordered_set<std::string> target_type_names;
  if (target.registration != nullptr) {
    const vef_registration_t *reg = target.registration;
    for (unsigned int i = 0; i < reg->type_count; ++i) {
      const vef_type_desc_t *t = reg->types[i];
      if (t == nullptr || t->name == nullptr) continue;
      TargetTypeLength length;
      length.persisted_length = static_cast<int64_t>(t->persisted_length);
      if (t->protocol >= VEF_PROTOCOL_3 &&
          target.negotiated_protocol >= VEF_PROTOCOL_3) {
        length.max_persisted_length =
            static_cast<int64_t>(t->max_persisted_length);
      }
      if (t->protocol >= VEF_PROTOCOL_5 &&
          target.negotiated_protocol >= VEF_PROTOCOL_5) {
        length.variable_length = t->variable_length;
      }
      target_lengths[t->name] = length;
      target_type_names.insert(t->name);
    }
  }

  // Parse the target registration as loading it at restart would: its type
  // descriptors (for resolve_params), index types and index profiles. A target
  // that does not parse would fail at restart, so it fails here.
  std::unordered_set<std::string> target_index_type_names;
  std::unordered_set<std::string> target_profile_names;
  std::unordered_map<std::string, bool> target_binary_primary;
  UpdatePreCheckResult params_result = ok();
  {
    std::string parse_error;
    std::optional<ValidatedRegistration> validated =
        parse_extension_registration(target, input.extension_name,
                                     input.target_version, parse_error);
    std::optional<ValidatedPreviewCapabilities> preview;
    if (validated) {
      preview = parse_preview_capabilities(target, input.extension_name,
                                           input.target_version, parse_error);
    }
    if (!validated || !preview) {
      close_vef_extension(target);
      return fail("Cannot update extension '" + input.extension_name +
                  "': target version " + input.target_version +
                  " is invalid: " + parse_error);
    }
    for (const auto &it : preview->index_types) {
      target_index_type_names.insert(it.index_type_name());
    }
    for (const auto &ip : preview->index_profiles) {
      target_profile_names.insert(ip.profile_name());
    }
    for (const auto &td : validated->types) {
      target_binary_primary[td.type_name()] = td.binary_primary();
    }
    params_result = check_type_parameter_text(input, validated->types);
    // Calls into the target, so it runs before the unload below.
    if (params_result.ok)
      params_result = check_column_type_parameters(input, validated->types);
  }

  // Unload before running the remaining checks. They operate purely on the
  // harvested data; the target .so has no business staying loaded past the
  // harvest.
  close_vef_extension(target);

  UpdatePreCheckResult r;

  r = check_retained_types_storage_length(input, target_lengths);
  if (!r.ok) return r;

  r = check_retained_types_binary_primary(input, target_binary_primary);
  if (!r.ok) return r;

  r = check_dropped_types_have_no_dependents(input, target_type_names);
  if (!r.ok) return r;

  if (!params_result.ok) return params_result;

  r = check_dropped_index_types_have_no_dependents(
      input, target_index_type_names, target_profile_names);
  if (!r.ok) return r;

  return ok();
}

// NOTE: when adding a new extension-owned systable that participates in an
// UPDATE (i.e. its rows carry an extension_name + extension_version), both
// this function and the UNINSTALL EXTENSION code in sql_extension.cc need to
// be updated to walk the new map. See the TODO in
// veb_file.cc::load_installed_extensions for the planned centralization of
// this enumeration on VictionaryClient.
//
// TODO(villagesql): string parameters here are inconsistent -- names use
// const std::string & but target_so_path uses std::string + std::move.
// Settle on a single convention (probably std::string_view for the reads
// and std::string by-value for the one field that gets moved into `input`).
void BuildUpdatePreCheckSnapshot(const VictionaryReadView &view,
                                 const std::string &extension_name,
                                 const std::string &current_version,
                                 const std::string &target_version,
                                 std::string target_so_path,
                                 UpdatePreCheckInput *input) {
  input->extension_name = extension_name;
  input->current_version = current_version;
  input->target_version = target_version;
  input->target_so_path = std::move(target_so_path);
  input->server_protocol = static_cast<int>(vef_server_protocol_version);

  std::unordered_map<std::string, const TypeDescriptor *> current_descriptors;
  for (const auto *td : view.type_descriptors().get_all_committed()) {
    if (td == nullptr || td->extension_name() != extension_name ||
        td->extension_version() != current_version)
      continue;
    current_descriptors[td->type_name()] = td;
    CurrentTypeSnapshot s;
    s.type_name = td->type_name();
    s.persisted_length = td->persisted_length();
    s.max_persisted_length = td->max_persisted_length();
    s.variable_length = td->is_variable_length();
    s.binary_primary = td->binary_primary();
    input->current_types.push_back(std::move(s));
  }

  for (const auto *col : view.columns().get_all_committed()) {
    if (col == nullptr || col->extension_name != extension_name ||
        col->extension_version != current_version)
      continue;
    DependentColumnSnapshot s;
    s.db_name = col->db_name();
    s.table_name = col->table_name();
    s.column_name = col->column_name();
    s.type_name = col->type_name;
    const auto td = current_descriptors.find(col->type_name);
    const TypeParameters params = TypeParameters::from_json(
        col->type_parameters, td != current_descriptors.end()
                                  ? td->second->extension_protocol()
                                  : VEF_PROTOCOL_CURRENT);
    if (!params.has_error()) s.type_parameters = params.str();
    // The length the column was created with, for a type whose fixed length
    // comes from its parameters.
    if (!s.type_parameters.empty() && td != current_descriptors.end() &&
        !td->second->is_variable_length() &&
        td->second->resolve_params_fn().has_value()) {
      ResolvedTypeParams resolved{};
      char error_msg[VEF_MAX_ERROR_LEN] = {0};
      if (!td->second->resolve_params_fn()->invoke(s.type_parameters, &resolved,
                                                   error_msg)) {
        s.resolved_persisted_length = resolved.persisted_length;
      }
    }
    input->dependent_columns.push_back(std::move(s));
  }

  for (const auto *sp : view.sp_params().get_all_committed()) {
    if (sp == nullptr || sp->extension_name != extension_name ||
        sp->extension_version != current_version)
      continue;
    DependentSpParamSnapshot s;
    s.db_name = sp->db_name();
    s.sp_name = sp->sp_name();
    s.param_name = sp->param_name();
    s.type_name = sp->type_name;
    const auto td = current_descriptors.find(sp->type_name);
    const TypeParameters params = TypeParameters::from_json(
        sp->type_parameters, td != current_descriptors.end()
                                 ? td->second->extension_protocol()
                                 : VEF_PROTOCOL_CURRENT);
    if (!params.has_error()) s.type_parameters = params.str();
    input->dependent_sp_params.push_back(std::move(s));
  }

  std::unordered_map<uint64_t, const IndexEntry *> indexes_by_id;
  for (const auto *idx : view.custom_indexes().get_all_committed()) {
    if (idx == nullptr) continue;
    indexes_by_id[idx->index_id] = idx;
    if (idx->extension_name != extension_name ||
        idx->extension_version != current_version)
      continue;
    DependentIndexSnapshot s;
    s.db_name = idx->db_name();
    s.table_name = idx->table_name();
    s.index_name = idx->index_name();
    s.index_type_name = idx->index_type_name;
    input->dependent_indexes.push_back(std::move(s));
  }

  for (const auto *kp : view.custom_index_columns().get_all_committed()) {
    if (kp == nullptr || kp->profile_extension_name != extension_name ||
        kp->profile_extension_version != current_version)
      continue;
    const auto idx = indexes_by_id.find(kp->index_id());
    if (idx == indexes_by_id.end()) continue;
    DependentIndexProfileSnapshot s;
    s.db_name = idx->second->db_name();
    s.table_name = idx->second->table_name();
    s.index_name = idx->second->index_name();
    s.profile_name = kp->profile_name;
    input->dependent_index_profiles.push_back(std::move(s));
  }
}

}  // namespace veb
}  // namespace villagesql
