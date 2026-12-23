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

#include "villagesql/services/preview/session_var.h"

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <iterator>
#include <mutex>
#include <new>
#include <ranges>
#include <span>
#include <string>
#include <vector>

#include "my_dbug.h"
#include "my_sys.h"
#include "mysql/components/my_service.h"
#include "mysql/components/services/component_sys_var_service.h"
#include "mysql/components/services/mysql_system_variable.h"
#include "sql/current_thd.h"
#include "sql/server_component/component_sys_var_service_imp.h"
#include "sql/set_var.h"
#include "sql/sql_class.h"
#include "sql/sql_plugin_var.h"
#include "villagesql/include/error.h"
#include "villagesql/sdk/include/villagesql/abi/preview/session_var.h"
#include "villagesql/services/plugin_registry.h"

// Definition of the ABI's opaque handle (forward-declared in
// abi/preview/session_var.h at global scope). Holds only the per-session
// storage offset, which is identical on every connection and stable for the
// life of the registration, so session_var_read_int can resolve any connection
// thread's value from it with a lock-free offset load.
struct vef_session_var_handle {
  int offset;
};

namespace villagesql::services {

// Forward declarations: session readers for the vtable, defined below. The
// `cap` argument is the calling extension's descriptor-list pointer (the
// capability_config token), which the server maps to the extension name; the
// extension never names itself.
static bool session_var_get_int(const void *cap, const char *name,
                                long long *out);
static bool session_var_get_str(const void *cap, const char *name, void **val,
                                size_t *val_len);
static bool session_var_resolve_int_handle(
    const void *cap, const char *name, vef_session_var_handle_t **out_handle);
static bool session_var_read_int(const vef_session_var_handle_t *handle,
                                 long long *out);
static void session_var_free_handle(vef_session_var_handle_t *handle);

namespace {

static vef_preview_session_var_t g_session_var_vtable{
    VEF_PREVIEW_SESSION_VAR_ABI_VERSION,
    session_var_get_int,
    session_var_get_str,
    session_var_resolve_int_handle,
    session_var_read_int,
    session_var_free_handle};

const vef_session_var_service_t g_session_var_service{
    {VEF_SLOT_TAG_SESSION_VAR_SERVICE},
    session_var_get_int,
    session_var_get_str,
    session_var_resolve_int_handle,
    session_var_read_int,
    session_var_free_handle};

// A registered session variable and the extension it belongs to, so we can
// unregister it on extension uninstall. capability_config is the depopulate
// key (the descriptor list pointer this var came from).
struct RegisteredSessionVar {
  std::string extension_name;
  std::string var_name;
  const void *capability_config;
  // Set when an unregister failed or was skipped and the entry was put back.
  // Such an entry is left over from an earlier load. The next load of the
  // extension releases these entries and no others.
  bool kept;
};

std::mutex g_session_vars_mutex;
std::vector<RegisteredSessionVar> g_session_vars;

// Maps a capability_config token (the descriptor-list pointer the SDK passes as
// `cap`) to the extension that registered its variables. The extension name is
// bound here, server-side, at on_populate time; the extension never supplies
// it. Returns empty if the token is unknown (e.g. the capability is not
// currently loaded).
std::string extension_name_for_cap(const void *cap) {
  std::lock_guard<std::mutex> lock(g_session_vars_mutex);
  for (const RegisteredSessionVar &v : g_session_vars) {
    if (v.capability_config == cap) return v.extension_name;
  }
  return std::string();
}

// Reads the caller's session (THD-local) value of an extension variable as a
// newly allocated null-terminated string; the caller must free() it. Returns
// nullptr if there is no connection thread, the variable does not exist, or the
// read otherwise fails. Uses the mysql_system_variable_reader service with the
// current connection thread and "SESSION" scope, so the value returned is the
// per-connection value (the equivalent of THDVAR(current_thd, var)). The
// extension name is resolved from `cap` server-side and passed to the reader as
// the component name.
char *read_session_var_string(const void *cap, const char *name) {
  THD *thd = current_thd;
  // The reader errors on a SESSION read with a null THD, so a value can only be
  // resolved on a connection thread.
  if (thd == nullptr) return nullptr;

  const std::string extension_name = extension_name_for_cap(cap);
  if (extension_name.empty()) return nullptr;

  PluginRegistry registry;
  if (!registry.is_valid()) return nullptr;

  char *result = nullptr;
  {
    my_service<SERVICE_TYPE(mysql_system_variable_reader)> reader(
        "mysql_system_variable_reader", registry);
    if (reader.is_valid()) {
      // Two-try grow-and-retry: the reader fails and reports the required size
      // in val_len when the buffer is too small.
      char stack_buf[256];
      char *buf = stack_buf;
      size_t val_len = sizeof(stack_buf);
      void *val = buf;
      bool err = reader->get(thd, "SESSION", extension_name.c_str(), name, &val,
                             &val_len);
      char *heap_buf = nullptr;
      if (err && val_len > sizeof(stack_buf)) {
        heap_buf = static_cast<char *>(malloc(val_len));
        if (heap_buf != nullptr) {
          val = heap_buf;
          err = reader->get(thd, "SESSION", extension_name.c_str(), name, &val,
                            &val_len);
        }
      }
      if (!err) {
        result = static_cast<char *>(malloc(val_len + 1));
        if (result != nullptr) {
          memcpy(result, val, val_len);
          result[val_len] = '\0';
        }
      }
      free(heap_buf);
    }
  }

  return result;
}

// Moves every entry that matches out of g_session_vars.
template <typename Pred>
std::vector<RegisteredSessionVar> extract_registered_vars_if(Pred matches) {
  std::lock_guard<std::mutex> lock(g_session_vars_mutex);
  auto it = std::stable_partition(
      g_session_vars.begin(), g_session_vars.end(),
      [&](const RegisteredSessionVar &rv) { return !matches(rv); });
  std::vector<RegisteredSessionVar> extracted(
      std::make_move_iterator(it),
      std::make_move_iterator(g_session_vars.end()));
  g_session_vars.erase(it, g_session_vars.end());
  return extracted;
}

// Moves every entry registered from capability_config out of g_session_vars.
std::vector<RegisteredSessionVar> extract_registered_vars(
    const void *capability_config) {
  return extract_registered_vars_if([&](const RegisteredSessionVar &rv) {
    return rv.capability_config == capability_config;
  });
}

// Unregisters the variables of vars. Returns the entries whose variables could
// not be unregistered. As in sys_var.cc, any failure counts as still
// registered.
std::vector<RegisteredSessionVar> unregister_vars(
    SERVICE_TYPE(registry) * registry, std::vector<RegisteredSessionVar> vars) {
  DBUG_EXECUTE_IF("villagesql_cannot_unregister_vars", return vars;);
  my_service<SERVICE_TYPE(component_sys_variable_unregister)> unreg_svc(
      "component_sys_variable_unregister", registry);
  if (!unreg_svc.is_valid()) return vars;
  std::vector<RegisteredSessionVar> still_registered;
  for (RegisteredSessionVar &rv : vars) {
    if (unreg_svc->unregister_variable(rv.extension_name.c_str(),
                                       rv.var_name.c_str()))
      still_registered.push_back(std::move(rv));
  }
  return still_registered;
}

// Puts back the entries of variables that are still registered, so a later
// depopulate, or INSTALL of the same extension, retries unregistering them.
void restore_registered_vars(std::vector<RegisteredSessionVar> vars) {
  if (vars.empty()) return;
  LogVSQL(WARNING_LEVEL, "Could not unregister %zu session variable(s) of '%s'",
          vars.size(), vars.front().extension_name.c_str());
  for (RegisteredSessionVar &rv : vars) rv.kept = true;
  std::lock_guard<std::mutex> lock(g_session_vars_mutex);
  g_session_vars.insert(g_session_vars.end(),
                        std::make_move_iterator(vars.begin()),
                        std::make_move_iterator(vars.end()));
}

// Retries unregistering the variables that an earlier load of extension_name
// left registered. Registering the new ones under the same names would fail.
// They are found by extension name, not capability_config, because a reinstall
// from a replaced VEB loads a different library. Only kept entries match, so a
// call for one list of a load leaves the lists already registered by that load
// alone. Returns true, with error_message set, if some are still registered.
bool release_kept_vars(SERVICE_TYPE(registry) * registry,
                       const std::string &extension_name,
                       std::string &error_message) {
  std::vector<RegisteredSessionVar> kept =
      extract_registered_vars_if([&](const RegisteredSessionVar &rv) {
        return rv.kept && rv.extension_name == extension_name;
      });
  if (kept.empty()) return false;

  std::vector<RegisteredSessionVar> still_registered =
      unregister_vars(registry, std::move(kept));
  if (still_registered.empty()) return false;
  restore_registered_vars(std::move(still_registered));
  error_message = "Session variables of extension '" + extension_name +
                  "' from an earlier install are still registered. Restart "
                  "the server to install it again.";
  LogVSQL(ERROR_LEVEL, "%s", error_message.c_str());
  return true;
}

}  // namespace

vef_preview_session_var_t *preview_session_var_vtable() {
  return &g_session_var_vtable;
}

static bool session_var_get_int(const void *cap, const char *name,
                                long long *out) {
  if (out == nullptr) return true;
  // The reader returns every value as a string; INT variables come back as
  // their decimal representation.
  char *s = read_session_var_string(cap, name);
  if (s == nullptr) return true;
  *out = strtoll(s, nullptr, 10);
  free(s);
  return false;
}

static bool session_var_get_str(const void *cap, const char *name, void **val,
                                size_t *val_len) {
  if (val == nullptr || val_len == nullptr) return true;
  char *s = read_session_var_string(cap, name);
  if (s == nullptr) return true;
  *val = s;
  *val_len = strlen(s);
  return false;
}

static bool session_var_resolve_int_handle(
    const void *cap, const char *name, vef_session_var_handle_t **out_handle) {
  if (out_handle == nullptr) return true;
  *out_handle = nullptr;

  const std::string extension_name = extension_name_for_cap(cap);
  if (extension_name.empty()) return true;
  const char *prefix =
      extension_name == "mysql_server" ? "" : extension_name.c_str();

  // Resolve the variable by name once, under the server's lock, and capture its
  // per-session storage offset. Only INT, THD-local variables have a longlong
  // session slot that read_int can dereference.
  int found_offset = -1;
  auto fn = [&found_offset](const System_variable_tracker &, sys_var *var) {
    sys_var_pluginvar *pv = var->cast_pluginvar();
    if (pv == nullptr) return;
    if (!(pv->plugin_var->flags & PLUGIN_VAR_THDLOCAL)) return;
    if ((pv->plugin_var->flags & PLUGIN_VAR_TYPEMASK) != PLUGIN_VAR_LONGLONG)
      return;
    // The offset is stored immediately after the plugin_var header, the same
    // location real_value_ptr reads for a THD-local variable.
    found_offset = *reinterpret_cast<const int *>(pv->plugin_var + 1);
  };
  System_variable_tracker::make_tracker(prefix, name)
      .access_system_variable(current_thd, fn, Suppress_not_found_error::YES);

  if (found_offset < 0) return true;

  auto *handle = new (std::nothrow) vef_session_var_handle{found_offset};
  if (handle == nullptr) return true;
  *out_handle = handle;
  return false;
}

static bool session_var_read_int(const vef_session_var_handle_t *handle,
                                 long long *out) {
  if (handle == nullptr || out == nullptr) return true;
  THD *thd = current_thd;
  if (thd == nullptr) return true;
  // global_lock=true: a connection that predates this var's registration must
  // grow its THD dynamic-variable array on the first read, and that allocation
  // takes LOCK_global_system_variables (asserts ownership otherwise). Later
  // reads take the fast path and never re-lock. Matches the server's own
  // mysql_sys_var_int/bool accessors.
  const uchar *p = intern_sys_var_ptr(thd, handle->offset, true);
  if (p == nullptr) return true;
  *out = *reinterpret_cast<const long long *>(p);
  return false;
}

static void session_var_free_handle(vef_session_var_handle_t *handle) {
  delete handle;
}

namespace {

// Registers the variables of one descriptor list, keyed by the list's address.
// On failure, unregisters the ones it registered and returns true with
// error_message set.
bool register_list(SERVICE_TYPE(registry) * registry,
                   const std::string &extension_name,
                   const vef_session_var_descriptor_list_t *list,
                   std::string &error_message) {
  if (list == nullptr || list->vars == nullptr || list->var_count == 0)
    return false;

  for (uint32_t i = 0; i < list->var_count; i++) {
    const vef_session_var_desc_t *v = list->vars[i];
    // PLUGIN_VAR_THDLOCAL makes this a per-session variable; the server
    // allocates per-connection storage and stores an offset (no global
    // value pointer is needed, so variable_value is nullptr below).
    int flags = PLUGIN_VAR_RQCMDARG | PLUGIN_VAR_THDLOCAL;
    void *check_arg = nullptr;

    INTEGRAL_CHECK_ARG(longlong) int_arg;
    STR_CHECK_ARG(str) str_arg;
    memset(&int_arg, 0, sizeof(int_arg));
    memset(&str_arg, 0, sizeof(str_arg));

    switch (v->type) {
      case VEF_SESSION_VAR_INT:
        flags |= PLUGIN_VAR_LONGLONG;
        int_arg.def_val = static_cast<longlong>(v->integer.def_val);
        int_arg.min_val = static_cast<longlong>(v->integer.min_val);
        int_arg.max_val = static_cast<longlong>(v->integer.max_val);
        int_arg.blk_sz = 0;
        check_arg = &int_arg;
        break;
      case VEF_SESSION_VAR_STR:
        // PLUGIN_VAR_MEMALLOC tells the server to copy the string on SET,
        // which is required for the variable to be writable at runtime.
        flags |= PLUGIN_VAR_STR | PLUGIN_VAR_MEMALLOC;
        str_arg.def_val = const_cast<char *>(v->str.def_val);
        check_arg = &str_arg;
        break;
    }

    if (mysql_component_sys_variable_imp::register_variable_with_charset(
            extension_name.c_str(), v->name, flags,
            v->comment ? v->comment : "", nullptr, nullptr, check_arg, nullptr,
            v->type == VEF_SESSION_VAR_STR ? &my_charset_utf8mb4_bin
                                           : nullptr)) {
      LogVSQL(ERROR_LEVEL,
              "Failed to register session variable '%s' for extension '%s'",
              v->name, extension_name.c_str());
      error_message = std::string("Failed to register session variable '") +
                      v->name + "' for extension '" + extension_name + "'";
      // Roll back the variables registered so far. Any left registered go back
      // to g_session_vars, where a later depopulate, or INSTALL of the same
      // extension, retries them.
      restore_registered_vars(
          unregister_vars(registry, extract_registered_vars(list)));
      return true;
    }

    {
      std::lock_guard<std::mutex> lock(g_session_vars_mutex);
      g_session_vars.push_back({.extension_name = extension_name,
                                .var_name = std::string(v->name),
                                .capability_config = list,
                                .kept = false});
    }

    LogVSQL(INFORMATION_LEVEL,
            "Registered session variable '%s' for extension '%s'", v->name,
            extension_name.c_str());
  }

  return false;
}

// Unregisters the variables registered from one descriptor list. Returns true
// if some could not be unregistered. They stay recorded, so a later depopulate,
// or INSTALL of the same extension, retries them.
bool unregister_list(const void *list) {
  std::vector<RegisteredSessionVar> retired = extract_registered_vars(list);
  if (retired.empty()) return false;

  PluginRegistry registry;
  // villagesql_depopulate_no_registry takes the branch for a registry that is
  // not available.
  if (!registry.is_valid() ||
      DBUG_EVALUATE_IF("villagesql_depopulate_no_registry", true, false)) {
    restore_registered_vars(std::move(retired));
    return true;
  }
  std::vector<RegisteredSessionVar> still_registered =
      unregister_vars(registry, std::move(retired));
  const bool unreleased = !still_registered.empty();
  restore_registered_vars(std::move(still_registered));
  return unreleased;
}

// The descriptor lists of a request. The populate and depopulate hooks run
// only after the tag check, so config is a vef_session_var_request_t.
std::span<const vef_session_var_descriptor_list_t *const> request_lists(
    const vef_slot_header_t *config) {
  const auto *request =
      reinterpret_cast<const vef_session_var_request_t *>(config);
  if (request->count == 0 || request->items == nullptr) return {};
  return {request->items, request->count};
}

}  // namespace

bool on_populate_session_var(const PopulateContext &ctx,
                             std::string &error_message) {
  const auto *list = static_cast<const vef_session_var_descriptor_list_t *>(
      ctx.capability_config);
  if (list == nullptr || list->vars == nullptr || list->var_count == 0)
    return false;
  const std::string extension_name(ctx.extension_name);

  PluginRegistry registry;
  if (!registry.is_valid()) {
    error_message = "on_populate_session_var: failed to acquire registry";
    LogVSQL(ERROR_LEVEL, "%s", error_message.c_str());
    return true;
  }

  if (release_kept_vars(registry, extension_name, error_message)) return true;
  return register_list(registry, extension_name, list, error_message);
}

bool on_depopulate_session_var(const DepopulateContext &ctx) {
  return unregister_list(ctx.capability_config);
}

const vef_session_var_service_t *session_var_service() {
  return &g_session_var_service;
}

bool populate_session_var_request(const PopulateContext &ctx,
                                  const vef_slot_header_t *config,
                                  std::string &error_message) {
  const std::span<const vef_session_var_descriptor_list_t *const> lists =
      request_lists(config);
  if (lists.empty()) return false;
  const std::string extension_name(ctx.extension_name);

  PluginRegistry registry;
  if (!registry.is_valid()) {
    error_message = "populate_session_var_request: failed to acquire registry";
    LogVSQL(ERROR_LEVEL, "%s", error_message.c_str());
    return true;
  }

  // Once for the whole request, before any of its lists is registered.
  if (release_kept_vars(registry, extension_name, error_message)) return true;

  for (size_t i = 0; i < lists.size(); ++i) {
    if (register_list(registry, extension_name, lists[i], error_message)) {
      // A failed populate is not depopulated, so undo the earlier lists here.
      // Any variable that stays registered is kept, as on unload.
      for (size_t j = i; j-- > 0;) unregister_list(lists[j]);
      return true;
    }
  }
  return false;
}

bool depopulate_session_var_request(const DepopulateContext &,
                                    const vef_slot_header_t *config) {
  bool unreleased = false;
  for (const vef_session_var_descriptor_list_t *list :
       std::views::reverse(request_lists(config))) {
    if (unregister_list(list)) unreleased = true;
  }
  return unreleased;
}

}  // namespace villagesql::services
