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

#ifndef VILLAGESQL_VEB_SQL_EXTENSION_UPDATE_PRECHECK_H_
#define VILLAGESQL_VEB_SQL_EXTENSION_UPDATE_PRECHECK_H_

#include <cstdint>
#include <string>
#include <vector>

namespace villagesql {

class VictionaryReadView;

namespace veb {

// Pure pre-check entry point for the extension version-update path.
//
// The function owns the entire target-side load: it dlopens the target .so,
// calls vef_register, inspects the returned registration, runs all
// compatibility checks against the supplied current-state snapshot, and
// unloads the target before returning. It does NOT run any capability
// populate hooks against the live server -- the dlopen+vef_register cycle
// is the only thing that runs against the target binary in this process.
//
// Purity contract (load-bearing):
//   - No THD, no victionary handle, no globals beyond what is in the input.
//   - No logging, no SQL-error emission, no catalog access.
//   - Side effects are limited to dlopen / vef_register / vef_unregister /
//     dlclose on the target .so. No capability populate or depopulate.
//
// This shape is what lets the function relocate to a subprocess later
// without changing its body. In v2, a helper binary's main() would
// deserialize UpdatePreCheckInput from stdin, call this function, and
// serialize UpdatePreCheckResult back to stdout. The v1 in-process caller
// stays as-is.
//
// Capability on_check_update hooks are NOT invoked from here; they require
// an ABI shape that does not depend on THD or live catalog handles.
//
// TODO(villagesql-general): relocate the precheck out of the live server
// process. Phase 1 (this file) runs the dlopen + vef_register harvest
// in-process, which exposes the live server to static initializers and
// any side effects in the target .so. Phase 2 is a subprocess: the parent
// re-execs mysqld with a pre-check-mode flag, the child does the harvest
// under seccomp + rlimits + privilege drop, writes a framed result to a
// pipe, and exits. Phase 3 swaps the re-exec'd mysqld for a dedicated
// mysqld-vef-precheck helper binary for faster spawn.

// Storage length of a type in the installed version. Together these determine
// the length of the backing field of every column already created with the
// type, which must not change across an update (see
// check_retained_types_storage_length).
struct CurrentTypeSnapshot {
  std::string type_name;
  int64_t persisted_length{0};
  // Upper bound on the backing field for variable-length types; also set for
  // fixed-length parameterized types, where it bounds persisted_length.
  int64_t max_persisted_length{0};
  bool variable_length{false};
  // Whether the type's binary form is its primary form (binary_primary).
  bool binary_primary{false};
};

struct DependentColumnSnapshot {
  std::string db_name;
  std::string table_name;
  std::string column_name;
  std::string type_name;
  // The column's type parameters in canonical "key=value,..." form; empty for
  // a column without parameters.
  std::string type_parameters;
  // The storage length the installed version resolves type_parameters to, for
  // a parameterized fixed-length type; 0 otherwise.
  int64_t resolved_persisted_length{0};
};

// A custom index whose index type comes from the extension.
struct DependentIndexSnapshot {
  std::string db_name;
  std::string table_name;
  std::string index_name;
  std::string index_type_name;
};

// A key part of a custom index whose index profile comes from the extension.
struct DependentIndexProfileSnapshot {
  std::string db_name;
  std::string table_name;
  std::string index_name;
  std::string profile_name;
};

struct DependentSpParamSnapshot {
  std::string db_name;
  std::string sp_name;
  std::string param_name;
  std::string type_name;
  // The parameter's type parameters in canonical "key=value,..." form; empty
  // for a parameter without them.
  std::string type_parameters;
};

struct UpdatePreCheckInput {
  // Extension identity.
  std::string extension_name;
  std::string current_version;
  std::string target_version;

  // Filesystem path to the target .so. The caller resolves the VEB and
  // hands the path in; the precheck dlopens it.
  std::string target_so_path;

  // Highest VEF protocol the server supports. The precheck passes this to
  // vef_register; the negotiated protocol is min(server, target). Caller
  // reads this from villagesql::veb::vef_server_protocol_version.
  int server_protocol{0};

  // Current types provided by the installed extension version.
  std::vector<CurrentTypeSnapshot> current_types;

  // Columns and SP params that currently depend on this extension's types.
  // The dropped-type check fails if any dependent references a type that
  // is not present in the loaded target registration. The type-parameters
  // check runs the target's resolve_params on each column's parameters.
  std::vector<DependentColumnSnapshot> dependent_columns;
  std::vector<DependentSpParamSnapshot> dependent_sp_params;

  // Custom indexes and key parts that currently depend on this extension's
  // index types and profiles. The dropped-index check fails if any of them
  // references an index type or profile the target registration lacks, since
  // the apply moves their rows to the target version.
  std::vector<DependentIndexSnapshot> dependent_indexes;
  std::vector<DependentIndexProfileSnapshot> dependent_index_profiles;
};

struct UpdatePreCheckResult {
  bool ok{false};
  // Operator-facing error message. Empty when ok is true.
  std::string error_message;
};

// Run the pre-checks against the supplied snapshot. Returns a structured
// verdict. See file header comment for the purity contract.
//
// TODO(villagesql-preview): the target .so is dlopened in the live server
// here. vef_register itself is observably side-effect-free for a well-
// behaved extension (no capability populate is invoked), but static
// initializers in the target binary still run in this process. The planned
// v2 mitigation runs this function in a separate process so the target
// .so never touches the live server at all. The function signature is
// already shaped to make that lift mechanical -- the input struct is the
// wire format.
UpdatePreCheckResult RunUpdatePreCheck(const UpdatePreCheckInput &input);

// Populate `input` from the victionary: sets extension_name / current_version
// / target_version / target_so_path / server_protocol, then walks the
// type_descriptors, columns, sp_params, custom_indexes and
// custom_index_columns committed sets to populate the dependent snapshots.
//
// The caller holds a victionary read guard (or a write guard) across the
// call and passes it as `view`. The caller resolves the target VEB and
// constructs the .so path; this helper does not touch the filesystem.
void BuildUpdatePreCheckSnapshot(const VictionaryReadView &view,
                                 const std::string &extension_name,
                                 const std::string &current_version,
                                 const std::string &target_version,
                                 std::string target_so_path,
                                 UpdatePreCheckInput *input);

}  // namespace veb
}  // namespace villagesql

#endif  // VILLAGESQL_VEB_SQL_EXTENSION_UPDATE_PRECHECK_H_
