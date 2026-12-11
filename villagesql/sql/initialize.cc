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
#include "villagesql/sql/initialize.h"

#include "my_rapidjson_size_t.h"  // IWYU pragma: keep

#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <mysql/components/my_service.h>
#include <mysql/components/services/dynamic_privilege.h>
#include <string>
#include <unordered_set>
#include <vector>

#include "scope_guard.h"
#include "sql/auto_thd.h"
#include "sql/bootstrap.h"
#include "sql/dd/cache/dictionary_client.h"
#include "sql/mysqld.h"
#include "sql/opt_costconstantcache.h"
#include "sql/sd_notify.h"
#include "sql/sys_vars.h"
#include "sql/thd_raii.h"
#include "sql/transaction.h"
#include "string_with_len.h"
#include "villagesql/include/build_info.h"
#include "villagesql/include/error.h"
#include "villagesql/include/metrics.h"
#include "villagesql/include/version.h"
#include "villagesql/schema/schema_manager.h"
#include "villagesql/schema/victionary_client.h"
#include "villagesql/services/capability_registry.h"
#include "villagesql/sql/sys_view_metadata.h"
#include "villagesql/veb/veb_file.h"

namespace villagesql {

class Sys_var_villagesql_version : public Sys_var_charptr_func {
 public:
  Sys_var_villagesql_version(const char *name_arg, const char *comment_arg);
  const uchar *global_value_ptr(THD *thd, std::string_view) override;
};

Sys_var_villagesql_version::Sys_var_villagesql_version(const char *name_arg,
                                                       const char *comment_arg)
    : Sys_var_charptr_func(name_arg, comment_arg, GLOBAL) {}

const uchar *Sys_var_villagesql_version::global_value_ptr(THD *thd,
                                                          std::string_view) {
  std::string ver = villagesql::SchemaManager::get_version().to_string();
  size_t buf_size = ver.size() + 1;
  char *buf = (char *)thd->alloc(buf_size);
  if (should_assert_if_null(buf))
    my_error(ER_OUTOFMEMORY, MYF(ME_FATALERROR), buf_size);
  else
    std::copy(ver.data(), ver.data() + ver.length() + 1, buf);
  return (uchar *)buf;
}

static Sys_var_villagesql_version Sys_villagesql_schema_version(
    "villagesql_schema_version",
    "VillageSQL schema version number. \"\" indicates not initialized.");

class Sys_var_villagesql_server_version : public Sys_var_charptr_func {
 public:
  Sys_var_villagesql_server_version(const char *name_arg,
                                    const char *comment_arg);
  const uchar *global_value_ptr(THD *thd, std::string_view) override;
};

Sys_var_villagesql_server_version::Sys_var_villagesql_server_version(
    const char *name_arg, const char *comment_arg)
    : Sys_var_charptr_func(name_arg, comment_arg, GLOBAL) {}

const uchar *Sys_var_villagesql_server_version::global_value_ptr(
    THD *thd, std::string_view) {
  std::string ver = villagesql::GetBuildVersion().to_string();
  size_t buf_size = ver.size() + 1;
  char *buf = (char *)thd->alloc(buf_size);
  if (should_assert_if_null(buf))
    my_error(ER_OUTOFMEMORY, MYF(ME_FATALERROR), buf_size);
  else
    std::copy(ver.data(), ver.data() + ver.length() + 1, buf);
  return (uchar *)buf;
}

static Sys_var_villagesql_server_version Sys_villagesql_server_version(
    "villagesql_server_version", "VillageSQL server version.");

class Sys_var_villagesql_build_info : public Sys_var_charptr_func {
 public:
  Sys_var_villagesql_build_info(const char *name_arg, const char *comment_arg)
      : Sys_var_charptr_func(name_arg, comment_arg, GLOBAL) {}
  const uchar *global_value_ptr(THD *thd, std::string_view) override;
};

const uchar *Sys_var_villagesql_build_info::global_value_ptr(THD *thd,
                                                             std::string_view) {
  const BuildInfo &info = villagesql::GetBuildInfo();

  rapidjson::StringBuffer sb;
  rapidjson::Writer<rapidjson::StringBuffer> w(sb);
  w.StartObject();
  w.Key("git_sha");
  w.String(info.git_sha);
  w.Key("is_dirty");
  w.Bool(info.is_dirty());
  w.Key("files_added");
  w.Int(info.files_added);
  w.Key("files_deleted");
  w.Int(info.files_deleted);
  w.Key("files_modified");
  w.Int(info.files_modified);
  w.Key("build_timestamp");
  w.String(info.build_timestamp);
  w.Key("build_host");
  w.String(info.build_host);
  w.Key("build_os");
  w.String(info.build_os);
  w.Key("build_arch");
  w.String(info.build_arch);
  w.EndObject();

  size_t buf_size = sb.GetSize() + 1;
  char *buf = (char *)thd->alloc(buf_size);
  if (should_assert_if_null(buf))
    my_error(ER_OUTOFMEMORY, MYF(ME_FATALERROR), buf_size);
  else
    std::copy(sb.GetString(), sb.GetString() + sb.GetSize() + 1, buf);
  return (uchar *)buf;
}

static Sys_var_villagesql_build_info Sys_villagesql_build_info(
    "villagesql_build_info",
    "VillageSQL build metadata (JSON: git SHA, work-tree file counts, build "
    "timestamp/host/OS/arch).");

static Sys_var_uint Sys_villagesql_vef_server_protocol(
    "villagesql_vef_server_protocol",
    "Highest VEF protocol version supported by this server build",
    READ_ONLY NON_PERSIST GLOBAL_VAR(veb::vef_server_protocol_version),
    NO_CMD_LINE, VALID_RANGE(0, 255), DEFAULT(0), BLOCK_SIZE(1));

// Returns the name of an installed extension that needs
// vsql_allow_preview_extensions, or an empty string if there is none.
static std::string installed_extension_needing_opt_in() {
  VictionaryClient &vclient = VictionaryClient::instance();
  if (!vclient.is_initialized()) return {};
  auto guard = vclient.get_read_lock();
  for (const ExtensionDescriptor *desc :
       vclient.extension_descriptors().get_all_committed()) {
    const vef_registration_t *reg = desc->registration().registration;
    if (services::needs_preview_opt_in(reg)) return desc->extension_name();
  }
  return {};
}

static bool check_allow_preview_extensions(sys_var *, THD *, set_var *var) {
  const bool new_value = var->save_result.ulonglong_value != 0;

  // Both directions are rejected via SET GLOBAL; only SET PERSIST is allowed.
  if (var->type == OPT_GLOBAL) {
    villagesql_error(
        "vsql_allow_preview_extensions must be set with SET PERSIST, "
        "not SET GLOBAL, to ensure the setting survives server restart",
        MYF(0));
    return true;
  }

  if (!new_value) {
    // TODO(villagesql-preview): There is a TOCTOU race between this check and
    // the actual variable write: another thread could INSTALL a preview
    // extension after we check but before the variable is set to OFF. Fixing
    // this requires making the check-and-set atomic with INSTALL EXTENSION,
    // e.g. by performing the assignment inside ON_UPDATE while holding the
    // VictionaryClient write lock (which INSTALL EXTENSION also holds).
    // SET ... = OFF is rejected while an extension that needs the flag is
    // installed.
    const std::string name = installed_extension_needing_opt_in();
    if (!name.empty()) {
      villagesql_error(
          "Cannot set vsql_allow_preview_extensions = OFF while extension "
          "'%s' is installed. It is built against the dev ABI or uses preview "
          "capabilities. Uninstall it first.",
          MYF(0), name.c_str());
      return true;
    }
  }
  return false;
}

static Sys_var_bool Sys_vsql_allow_preview_extensions(
    "vsql_allow_preview_extensions",
    "Allow loading extensions built against the dev ABI or that use preview "
    "capabilities. Both are unstable and may change or be removed without "
    "notice.",
    GLOBAL_VAR(vsql_allow_preview_extensions), CMD_LINE(OPT_ARG),
    DEFAULT(false), NO_MUTEX_GUARD, NOT_IN_BINLOG,
    ON_CHECK(check_allow_preview_extensions), ON_UPDATE(nullptr), nullptr,
    sys_var::PARSE_EARLY);

bool bootstrap_for_init_file(THD *thd) {
  if (SchemaManager::bootstrap(thd)) {
    sysd::notify("STATUS=VillageSQL bootstrap for init-file unsuccessful\n");
    return true;
  }
  sysd::notify("STATUS=VillageSQL bootstap for init-file successful\n");
  return false;
}

namespace {

static bool do_init_extension_infrastructure(THD *thd) {
  // Transaction handling explanation:
  // During server startup, we need to read system tables
  // (villagesql.extensions, etc.). MySQL requires proper transaction context
  // for all table operations, even reads.
  //
  // The Disable_autocommit_guard temporarily disables autocommit, which
  // implicitly starts a transaction. This ensures all our operations happen in
  // a single transaction context.
  //
  // We need both trans_commit_stmt() and trans_commit() (or their rollback
  // versions):
  // - trans_commit_stmt(): Commits the statement-level transaction
  // - trans_commit(): Commits the full transaction
  //
  // This two-level commit is necessary because MySQL separates statement and
  // transaction contexts. Some operations might set
  // THD::transaction_rollback_request which requires the full transaction
  // rollback, not just statement rollback.
  //
  // This pattern is copied from mysql_component_infrastructure_init() to ensure
  // consistency with how MySQL handles system table access during startup.
  const Disable_autocommit_guard autocommit_guard(thd);
  const dd::cache::Dictionary_client::Auto_releaser scope_releaser(
      thd->dd_client());

  // Roll back on any failure below, including the commit.
  auto rollback_guard = create_scope_guard([thd] {
    trans_rollback_stmt(thd);
    // Full rollback in case we have THD::transaction_rollback_request.
    trans_rollback(thd);
  });

  if (SchemaManager::init(thd)) return true;

  // Repair the sys view metadata that installing the VillageSQL
  // INFORMATION_SCHEMA overrides rewrote. Best effort by design: it logs its
  // own failures and never fails startup, because the metadata is display only
  // and the likeliest failure is upstream drift rather than a broken
  // dictionary.
  refresh_sys_view_metadata(thd);

  // Load installed extensions from villagesql.extensions table
  // This validates manifests and cleans up orphaned expansion directories
  if (villagesql::veb::load_installed_extensions(thd)) {
    LogVSQL(ERROR_LEVEL, "Extension loading failed");
    return true;
  }

  if (trans_commit_stmt(thd) || trans_commit(thd)) {
    return true;
  }

  rollback_guard.release();
  return false;
}

}  // namespace

bool reload_after_binlog_recovery() {
  // An Auto_THD, as dd::reset_tables_and_tablespaces() uses right after this.
  // A bootstrap thread would take a thread ID and shift the connection IDs
  // that clients see.
  Auto_THD thd;
  const dd::cache::Dictionary_client::Auto_releaser scope_releaser(
      thd.thd->dd_client());
  if (VictionaryClient::instance().reload_ddl_tables(thd.thd)) {
    LogVSQL(ERROR_LEVEL, "Failed to reload system tables after recovery");
    return true;
  }
  return false;
}

/**
  For now, this just initializes villagesql system tables.

  @return Status of performed operation
  @retval false success
  @retval true failure
*/
bool init_extension_infrastructure() {
  sysd::notify("STATUS=VillageSQL initialization in progress\n");

  // Register the EXTENSION_ADMIN dynamic privilege that guards the extension
  // DDL (INSTALL/UNINSTALL/ALTER EXTENSION).
  {
    my_service<SERVICE_TYPE(dynamic_privilege_register)> priv_service(
        "dynamic_privilege_register.mysql_server", srv_registry);
    if (!priv_service.is_valid() ||
        priv_service->register_privilege(STRING_WITH_LEN("EXTENSION_ADMIN"))) {
      LogVSQL(ERROR_LEVEL, "Failed to register EXTENSION_ADMIN privilege");
      sysd::notify("STATUS=VillageSQL initialization unsuccessful\n");
      return true;
    }
  }

  villagesql::services::register_builtin_capabilities();

  // Register status variables before the bootstrap thread below loads
  // installed extensions, so load events are tracked. Failure here is
  // non-fatal but unlikely (bad_alloc or bootstrap failure).
  (void)villagesql::metrics::register_status_variables();

  // We need a temporary THD during boot
  // The initialization code may update table settings, in order to avoid
  // locking and avoid asserts in the locking code, run on a bootstrap dd system
  // thread.
  //
  // The optimizer cost model is not initialized at this point in startup --
  // init_server_components() tears it down after each bootstrap DDL phase and
  // only brings it up for good later. refresh_sys_view_metadata() re-creates
  // ALGORITHM=TEMPTABLE sys views, and create_tmp_table() reaches into the cost
  // model, so bracket the thread the same way init_server_components() does.
  init_optimizer_cost_module(true);
  const bool init_failed = bootstrap::run_bootstrap_thread(
      nullptr, nullptr, &do_init_extension_infrastructure,
      SYSTEM_THREAD_DD_INITIALIZE);
  delete_optimizer_cost_module();

  if (init_failed) {
    LogVSQL(ERROR_LEVEL, "Failed to initialize");
    sysd::notify("STATUS=VillageSQL initialization unsuccessful\n");
    return true;
  }

  sysd::notify("STATUS=VillageSQL initialization successful\n");
  return false;
}

void run_extension_init_hooks() {
  VictionaryClient &vclient = VictionaryClient::instance();
  if (!vclient.is_initialized()) return;

  // A hook may run SQL or set one of its own variables, either of which can
  // take the VictionaryClient lock, so collect the registrations under the
  // read lock and release it before calling out to the extension. The set is
  // stable: this runs before the server accepts connections, so no
  // INSTALL/UNINSTALL EXTENSION can mutate it.
  std::vector<const vef_registration_t *> targets;
  {
    auto guard = vclient.get_read_lock();
    for (const ExtensionDescriptor *desc :
         vclient.extension_descriptors().get_all_committed()) {
      const veb::ExtensionRegistration &reg = desc->registration();
      if (should_assert_if_null(reg.registration)) continue;
      targets.push_back(reg.registration);
    }
  }

  for (const vef_registration_t *reg : targets) veb::run_extension_on_init(reg);
}

// Extensions whose capabilities phase 1 could not fully release. Phase 2 leaves
// them loaded. Only touched during single-threaded shutdown.
static std::unordered_set<const vef_registration_t *> g_unreleased_extensions;

void depopulate_extension_capabilities() {
  VictionaryClient &vclient = VictionaryClient::instance();
  if (!vclient.is_initialized()) {
    LogVSQL(INFORMATION_LEVEL,
            "VillageSQL extension infrastructure never initialized");
    return;
  }

  LogVSQL(INFORMATION_LEVEL,
          "Depopulating capabilities for VillageSQL extensions");

  // See initialize.h for why this is phase 1 and must run before
  // wait_till_no_thd()/plugin_shutdown() while leaving the .so files loaded.
  //
  // depopulate_capabilities() BLOCKS: on_depopulate_thread_worker joins the
  // extension's background thread, and statement_event/auth spin until their
  // in-flight extension calls drain. Those extension callbacks may themselves
  // take the VictionaryClient lock (e.g. a worker or statement-event handler
  // touching a custom type). We therefore snapshot the registrations under a
  // read lock and RELEASE it before depopulating: holding the VictionaryClient
  // lock across depopulate would invert lock order against a connection thread
  // that is mid-callback and about to take the lock (or in rollback_all_tables,
  // which takes the write lock) -> deadlock, since wait_till_no_thd() has not
  // yet run and those threads are still draining. The committed descriptor set
  // is stable without the lock here: listeners are closed and connections have
  // been killed, so no INSTALL/UNINSTALL EXTENSION can mutate it.
  //
  // TODO(villagesql): the only reason this must run before wait_till_no_thd()
  // is that thread_worker registers THDs that nothing but depopulation reaps
  // (poll-based workers don't wake on set_kill_conn, only on their stop pipe).
  // If we make those workers respond to the global shutdown signal so they
  // self-exit and remove their THDs during the normal kill window, this call
  // could move to after wait_till_no_thd() (still before plugin_shutdown()).
  // At that point no connection or worker threads are alive, so the lock-order
  // inversion above cannot occur and the snapshot-and-release dance becomes
  // unnecessary - a plain locked iteration would do. It stays two phases
  // regardless: phase 2 must remain after innodb_shutdown().
  struct DepopulateTarget {
    const vef_registration_t *registration;
    std::string name;
    std::string version;
  };
  std::vector<DepopulateTarget> targets;
  {
    auto guard = vclient.get_read_lock();
    for (const ExtensionDescriptor *desc :
         vclient.extension_descriptors().get_all_committed()) {
      const veb::ExtensionRegistration &reg = desc->registration();
      // A committed descriptor is only inserted after a successful
      // load_vef_extension(), so both registration and dlhandle are always
      // populated. Assert the full invariant here (phase 2 relies on dlhandle)
      // so the "registration set but dlhandle null" state cannot slip through;
      // skip defensively in release if it is ever broken.
      if (should_assert_if_null(reg.registration) ||
          should_assert_if_null(reg.dlhandle))
        continue;
      targets.push_back({reg.registration, desc->extension_name(),
                         desc->extension_version()});
    }
  }

  for (const DepopulateTarget &target : targets) {
    LogVSQL(INFORMATION_LEVEL,
            "Depopulating capabilities for extension '%s' version '%s'",
            target.name.c_str(), target.version.c_str());
    // The extension's unload hook runs first so it still has its capabilities.
    // Phase 2 only dlcloses, which is too late for a hook to do anything.
    veb::run_extension_on_deinit(target.registration);
    if (services::depopulate_capabilities(
            {.reason = services::UnloadReason::kShutdown},
            target.registration)) {
      LogVSQL(WARNING_LEVEL,
              "Keeping extension '%s' loaded: some of its capabilities could "
              "not be released",
              target.name.c_str());
      g_unreleased_extensions.insert(target.registration);
    }
  }
}

void destroy_extension_state() {
  VictionaryClient &vclient = VictionaryClient::instance();

  // Phase 2: now that InnoDB has finished shutting down and no longer
  // references extension-provided storage interfaces, unload the .so files and
  // destroy the extension state. Capabilities were already depopulated in
  // depopulate_extension_capabilities().
  if (vclient.is_initialized()) {
    // Release the write lock before destroy() below tears the lock down.
    auto guard = vclient.get_write_lock();
    for (const ExtensionDescriptor *desc :
         vclient.extension_descriptors().get_all_committed()) {
      const veb::ExtensionRegistration &reg = desc->registration();
      // As in phase 1, a committed descriptor always has an open dlhandle;
      // skip defensively in release if that invariant is ever broken.
      if (should_assert_if_null(reg.dlhandle)) continue;
      // Phase 1 could not release everything for this one, and the server may
      // still reference it; see depopulate_capabilities().
      if (g_unreleased_extensions.contains(reg.registration)) continue;
      LogVSQL(INFORMATION_LEVEL, "Unloading extension '%s' version '%s'",
              desc->extension_name().c_str(),
              desc->extension_version().c_str());
      veb::close_vef_extension(reg);
    }
  }

  vclient.destroy();
  SchemaManager::deinit();
  villagesql::metrics::unregister_status_variables();
  LogVSQL(INFORMATION_LEVEL,
          "VillageSQL extension infrastructure deinitialized");
}

}  // namespace villagesql
