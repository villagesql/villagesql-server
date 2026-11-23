// Copyright (c) 2026 VillageSQL Contributors
//
// This program is free software; you can redistribute it and/or
// modify it under the terms of the GNU General Public License
// as published by the Free Software Foundation; either version 2
// of the License, or (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program; if not, see <https://www.gnu.org/licenses/>.

#include "villagesql/services/preview/status_var.h"

#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "my_dbug.h"
#include "mysql/components/my_service.h"
#include "mysql/components/services/component_status_var_service.h"
#include "mysql/status_var.h"
#include "villagesql/include/error.h"
#include "villagesql/sdk/include/villagesql/abi/preview/status_var.h"
#include "villagesql/sdk/include/villagesql/abi/types.h"
#include "villagesql/services/plugin_registry.h"

namespace villagesql::services {

namespace {

vef_preview_status_var_t g_status_var_vtable{
    VEF_PREVIEW_STATUS_VAR_ABI_VERSION};

// One registered status variable together with its SHOW_VAR storage.
// The SHOW_VAR array must remain valid until unregister_variable() is called.
struct RegisteredStatusVar {
  std::string full_name;
  SHOW_VAR show_var[2];
};

// Tracks all registered status vars for one extension load.
struct ExtensionStatusVars {
  std::string extension_name;
  std::list<std::unique_ptr<RegisteredStatusVar>> vars;
};

std::mutex g_mutex;
// Keyed by capability_config pointer so on_depopulate can look up by it.
std::unordered_map<const void *, ExtensionStatusVars> g_extensions;

// Unregisters entry's variables and drops the ones that were. Leaves in
// entry.vars any that could not be unregistered, whose SHOW_VAR the server
// still lists, so they must stay alive.
void unregister_status_vars(ExtensionStatusVars &entry) {
  DBUG_EXECUTE_IF("villagesql_cannot_unregister_vars", return;);
  PluginRegistry registry;
  // villagesql_depopulate_no_registry takes the branch for a registry that is
  // not available.
  if (!registry.is_valid() ||
      DBUG_EVALUATE_IF("villagesql_depopulate_no_registry", true, false))
    return;
  my_service<SERVICE_TYPE(status_variable_registration)> reg_svc(
      "status_variable_registration", registry);
  if (!reg_svc.is_valid()) return;
  std::erase_if(entry.vars,
                [&](const std::unique_ptr<RegisteredStatusVar> &rsv) {
                  return !reg_svc->unregister_variable(rsv->show_var);
                });
}

// Keeps an extension's still-registered variables in g_extensions, where a
// later depopulate, or INSTALL of the same extension, retries them.
void keep_registered_status_vars(const void *capability_config,
                                 ExtensionStatusVars entry) {
  LogVSQL(WARNING_LEVEL, "Could not unregister %zu status variable(s) of '%s'",
          entry.vars.size(), entry.extension_name.c_str());
  std::lock_guard<std::mutex> lock(g_mutex);
  g_extensions.emplace(capability_config, std::move(entry));
}

}  // namespace

vef_preview_status_var_t *preview_status_var_vtable() {
  return &g_status_var_vtable;
}

bool on_populate_status_var(const PopulateContext &ctx,
                            std::string &error_message) {
  const auto *list = static_cast<const vef_status_var_descriptor_list_t *>(
      ctx.capability_config);
  if (list == nullptr || list->var_count == 0) return false;

  PluginRegistry registry;
  if (!registry.is_valid()) {
    error_message = "on_populate_status_var: failed to acquire plugin registry";
    LogVSQL(ERROR_LEVEL, "%s", error_message.c_str());
    return true;
  }

  my_service<SERVICE_TYPE(status_variable_registration)> reg_svc(
      "status_variable_registration", registry);
  if (!reg_svc.is_valid()) {
    error_message =
        "on_populate_status_var: status_variable_registration unavailable";
    LogVSQL(ERROR_LEVEL, "%s", error_message.c_str());
    return true;
  }

  ExtensionStatusVars entry;
  entry.extension_name = std::string(ctx.extension_name);

  for (uint32_t i = 0; i < list->var_count; ++i) {
    const vef_status_var_desc_t *v = list->vars[i];

    enum_mysql_show_type show_type;
    char *value_ptr;
    switch (v->type) {
      case VEF_STATUS_VAR_INT:
        show_type = SHOW_LONGLONG;
        value_ptr = reinterpret_cast<char *>(v->integer_ptr);
        break;
      case VEF_STATUS_VAR_DOUBLE:
        show_type = SHOW_DOUBLE;
        value_ptr = reinterpret_cast<char *>(v->double_ptr);
        break;
      default:
        LogVSQL(ERROR_LEVEL,
                "Extension '%s' status variable '%s' has unknown type %d",
                entry.extension_name.c_str(), v->name,
                static_cast<int>(v->type));
        continue;
    }

    auto rsv = std::make_unique<RegisteredStatusVar>();
    rsv->full_name = entry.extension_name + "." + v->name;
    rsv->show_var[0] = {rsv->full_name.c_str(), value_ptr, show_type,
                        SHOW_SCOPE_GLOBAL};
    rsv->show_var[1] = {nullptr, nullptr, SHOW_UNDEF, SHOW_SCOPE_GLOBAL};

    if (reg_svc->register_variable(rsv->show_var)) {
      error_message = std::string("Failed to register status variable '") +
                      rsv->full_name + "' for extension '" +
                      entry.extension_name + "'";
      LogVSQL(ERROR_LEVEL, "%s", error_message.c_str());
      // Roll back the variables registered so far. Any left registered stay in
      // g_extensions, where the depopulate that follows this failed populate
      // retries them.
      unregister_status_vars(entry);
      if (!entry.vars.empty())
        keep_registered_status_vars(ctx.capability_config, std::move(entry));
      return true;
    }

    LogVSQL(INFORMATION_LEVEL,
            "Registered status variable '%s' for extension '%s'", v->name,
            entry.extension_name.c_str());
    entry.vars.push_back(std::move(rsv));
  }

  std::lock_guard<std::mutex> lock(g_mutex);
  g_extensions.emplace(ctx.capability_config, std::move(entry));
  return false;
}

bool on_depopulate_status_var(const DepopulateContext &ctx) {
  ExtensionStatusVars entry;
  {
    std::lock_guard<std::mutex> lock(g_mutex);
    auto it = g_extensions.find(ctx.capability_config);
    if (it == g_extensions.end()) return false;
    // Move the entry out so we can unregister without holding the lock.
    entry = std::move(it->second);
    g_extensions.erase(it);
  }

  unregister_status_vars(entry);
  if (entry.vars.empty()) return false;
  keep_registered_status_vars(ctx.capability_config, std::move(entry));
  return true;
}

}  // namespace villagesql::services
