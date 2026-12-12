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

#include "villagesql/schema/victionary_client.h"

#include <algorithm>
#include <chrono>
#include <thread>
#include <unordered_set>

#include "my_inttypes.h"
#include "scope_guard.h"
#include "sql/auth/auth_common.h"
#include "sql/auth/sql_security_ctx.h"
#include "sql/field.h"
#include "sql/handler.h"
#include "sql/sql_base.h"
#include "sql/sql_class.h"
#include "sql/table.h"
#include "sql/thd_raii.h"
#include "villagesql/include/error.h"
#include "villagesql/schema/schema_manager.h"

namespace villagesql {

namespace {

// What one thread is reading: the generation of the snapshot, or 0 for none.
// Generations start at 1.
struct ReaderRecord {
  std::atomic<uint64_t> generation{0};
};

// The records of all threads that have read the victionary and still live.
struct ReaderRecords {
  std::mutex mutex;
  std::unordered_set<const ReaderRecord *> records;
};

// Never destroyed: a thread can exit, and remove its record, after the
// destructors of static objects have started to run.
ReaderRecords &AllReaderRecords() {
  static ReaderRecords *all = new ReaderRecords;
  return *all;
}

// A thread's record, registered for as long as the thread lives.
class ThisThreadReader {
 public:
  ThisThreadReader() {
    ReaderRecords &all = AllReaderRecords();
    const std::lock_guard<std::mutex> lock(all.mutex);
    all.records.insert(&m_record);
  }

  ~ThisThreadReader() {
    ReaderRecords &all = AllReaderRecords();
    const std::lock_guard<std::mutex> lock(all.mutex);
    all.records.erase(&m_record);
  }

  ThisThreadReader(const ThisThreadReader &) = delete;
  ThisThreadReader &operator=(const ThisThreadReader &) = delete;

  ReaderRecord &record() { return m_record; }

 private:
  ReaderRecord m_record;
};

ReaderRecord &ThisThreadReaderRecord() {
  static thread_local ThisThreadReader reader;
  return reader.record();
}

}  // namespace

void VictionaryReaderRegistry::begin_read(uint64_t generation) {
  assert(generation != 0);
  ReaderRecord &record = ThisThreadReaderRecord();
  assert(record.generation.load() == 0 &&
         "This thread is already reading a snapshot");
  record.generation.store(generation);
}

void VictionaryReaderRegistry::end_read() {
  ThisThreadReaderRecord().generation.store(0);
}

void VictionaryReaderRegistry::wait_for_readers_before(uint64_t generation) {
  assert(ThisThreadReaderRecord().generation.load() == 0 &&
         "A thread cannot wait for its own read to end");

  ReaderRecords &all = AllReaderRecords();
  for (;;) {
    {
      const std::lock_guard<std::mutex> lock(all.mutex);
      const bool older_reader =
          std::ranges::any_of(all.records, [&](const ReaderRecord *record) {
            const uint64_t reading = record->generation.load();
            return reading != 0 && reading < generation;
          });
      if (!older_reader) return;
    }
    // A reader holds its snapshot for the life of a guard, so this is short.
    // The writers that wait are rare (UNINSTALL EXTENSION), so poll instead
    // of making every reader signal when it stops reading.
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
}

// Builds the next snapshot from the published one and publishes it. This is
// the only way the committed victionary state changes.
//
// A writer holds the writer mutex for as long as it lives, so that it
// starts from the snapshot the previous writer published. Until it
// publishes, nothing it does is visible to anyone else, and a writer that is
// destroyed without publishing changes nothing.
//
// Until readers stop taking the victionary lock, the caller also holds that
// lock in write mode: readers use the published snapshot without keeping it
// alive themselves, so it cannot be replaced while one of them is reading.
class VictionarySnapshotWriter {
 public:
  explicit VictionarySnapshotWriter(VictionaryClient &client)
      : m_client(client),
        m_writer_lock(client.m_writer_mutex),
        m_next(new VictionarySnapshot(*client.m_snapshot)) {
    m_client.assert_write_lock_held();
  }

  // The next snapshot as built so far: the published one with this writer's
  // changes.
  const VictionarySnapshot &next() const { return *m_next; }

  // The map held by member, to change. The first call for a map replaces it,
  // in the next snapshot, with a copy of its own; the maps that are never
  // edited stay shared with the published snapshot.
  template <typename Map>
  Map &edit(std::shared_ptr<const Map> VictionarySnapshot::*member) {
    std::shared_ptr<const Map> &map = (*m_next).*member;
    if (map == (*m_client.m_snapshot).*member) map = map->clone();
    // The map is this writer's own copy, made non-const above or in
    // replace_with_empty() and not published yet, so it can be changed.
    return const_cast<Map &>(*map);
  }

  // As edit(), but the map starts out empty instead of as a copy.
  template <typename Map>
  Map &replace_with_empty(
      std::shared_ptr<const Map> VictionarySnapshot::*member) {
    std::shared_ptr<Map> empty = std::make_shared<Map>(&m_client.m_lock);
    (*m_next).*member = empty;
    return *empty;
  }

  // Makes the next snapshot the published one. entries_changed says whether
  // a committed entry was added, changed or removed, which starts a new
  // victionary generation; creating a context on first use does not.
  // The writer must not be used afterwards.
  void publish(bool entries_changed) {
    if (entries_changed) BumpVictionaryGeneration();
    m_next->m_generation = VictionaryGeneration();
    m_client.m_snapshot = std::move(m_next);
  }

 private:
  VictionaryClient &m_client;
  std::lock_guard<std::mutex> m_writer_lock;
  std::shared_ptr<VictionarySnapshot> m_next;
};

// ===== VictionaryClient implementation =====

VictionaryClient &VictionaryClient::instance() {
  static VictionaryClient instance;
  return instance;
}

VictionaryClient::~VictionaryClient() {
  if (m_initialized.load()) {
    // During program shutdown, logging system may be destroyed
    // So we skip the destroy() call which logs messages
    // Just clean up the lock directly
    mysql_rwlock_destroy(&m_lock);
    m_initialized.store(false);
  }
}

bool VictionaryClient::init(THD *thd) {
  // Check if already initialized or currently initializing - both are errors
  if (should_assert_if_true(m_initialized.load()) ||
      m_initializing.exchange(true)) {
    LogVSQL(ERROR_LEVEL, "VictionaryClient initialized twice!");
    return true;
  }

  // Clear the flag when done, even for errors
  auto guard = create_scope_guard([this]() { m_initializing.store(false); });

  if (should_assert_if_null(thd)) {
    LogVSQL(ERROR_LEVEL, "THD invalid for VictionaryClient!");
    return true;
  }

  // Initialize the rwlock. We need to do this here, instead of in the
  // constructor, since we do lazy initialization of the singleton.
  if (should_assert_if_true(mysql_rwlock_init(PSI_NOT_INSTRUMENTED, &m_lock))) {
    LogVSQL(ERROR_LEVEL, "Failed to initialize VictionaryClient lock");
    return true;
  }

  // Bad table contents (e.g. duplicate canonical keys) are a datadir
  // fault, not a code bug, so no assert.
  if (reload_all_tables(thd)) {
    LogVSQL(ERROR_LEVEL, "Failed to load all villagesql tables");
    return true;
  }

  m_initialized.store(true);

  LogVSQL(INFORMATION_LEVEL, "VictionaryClient initialized");
  return false;
}

bool VictionaryClient::init_for_testing() {
  // Check if already initialized or currently initializing - both are errors
  if (should_assert_if_true(m_initialized.load() ||
                            m_initializing.exchange(true))) {
    LogVSQL(ERROR_LEVEL, "VictionaryClient initialized twice!");
    return true;
  }

  // Clear the flag when done, even for errors
  auto guard = create_scope_guard([this]() { m_initializing.store(false); });

  // Initialize the rwlock. We need to do this here, instead of in the
  // constructor, since we do lazy initialization of the singleton.
  if (should_assert_if_true(mysql_rwlock_init(PSI_NOT_INSTRUMENTED, &m_lock))) {
    LogVSQL(ERROR_LEVEL, "Failed to initialize VictionaryClient lock");
    return true;
  }

  // Skip loading from database tables - just mark as initialized
  m_initialized.store(true);

  LogVSQL(INFORMATION_LEVEL, "VictionaryClient initialized for testing");
  return false;
}

void VictionaryClient::destroy() {
  if (!m_initialized.load()) {
    return;
  }

  // Clear all tables
  clear_all_tables();

  // Destroy the lock
  mysql_rwlock_destroy(&m_lock);

  m_initialized.store(false);
  LogVSQL(INFORMATION_LEVEL, "VictionaryClient destroyed");
}

std::vector<const ColumnEntry *> VictionaryReadView::GetCustomColumnsForTable(
    const std::string &db_name, const std::string &table_name) const {
  if (!m_client.is_initialized()) {
    return {};
  }

  // Use get_prefix_committed to find all columns for this table
  return columns().get_prefix_committed(ColumnKeyPrefix(db_name, table_name));
}

std::vector<const SpParamEntry *> VictionaryReadView::GetCustomSpParamsForSP(
    const std::string &db_name, const std::string &sp_name) const {
  if (!m_client.is_initialized()) {
    return {};
  }

  return sp_params().get_prefix_committed(SpParamKeyPrefix(db_name, sp_name));
}

void VictionaryClient::wait_for_readers_of_older_snapshots() {
  // A guard held by this thread would count as a reader, and the wait would
  // never end.
  assert_lock_not_held();
  VictionaryReaderRegistry::wait_for_readers_before(VictionaryGeneration());
}

void VictionaryClient::commit_all_tables(VictionarySessionRef session) {
  // Callers must release any victionary lock first: taking the write lock
  // below while this thread holds the lock would self-deadlock.
  assert_lock_not_held();
  if (!m_initialized.load()) return;

  // Every transaction commit reaches this point. A session without
  // uncommitted operations has nothing to apply, whatever other sessions have
  // pending, so it does not take the global write lock.
  if (!session.has_uncommitted()) return;

  auto guard = get_write_guard();
  VictionarySnapshotWriter writer(*this);

  const bool changes_type_descriptors =
      writer.next().type_descriptors().has_uncommitted(session);
  const bool changes_index_type_descriptors =
      writer.next().index_type_descriptors().has_uncommitted(session);

  // Apply the session's operations to a copy of each map it changed.
  VictionarySnapshot::for_each_map([&](auto member) {
    if ((writer.next().*member)->has_uncommitted(session)) {
      writer.edit(member).commit(session);
    }
  });

  // A TypeContext or an IndexContext holds a raw pointer to its descriptor.
  // Remove the ones whose descriptor this commit deleted, including those
  // created after the deletion was marked, which nothing marked for deletion.
  if (changes_type_descriptors) {
    const auto &descriptors = writer.next().type_descriptors();
    writer.edit(&VictionarySnapshot::m_type_contexts)
        .erase_committed_if([&](const TypeContext &tc) {
          return descriptors.get_committed(tc.key().descriptor_key()) !=
                 tc.descriptor();
        });
  }
  if (changes_index_type_descriptors) {
    const auto &descriptors = writer.next().index_type_descriptors();
    writer.edit(&VictionarySnapshot::m_index_contexts)
        .erase_committed_if([&](const IndexContext &ic) {
          return descriptors.get_committed(ic.key().descriptor_key()) !=
                 ic.descriptor();
        });
  }

  writer.publish(/*entries_changed=*/true);
}

void VictionaryClient::rollback_all_tables(VictionarySessionRef session) {
  // Callers must release any victionary lock first: taking the write lock
  // below while this thread holds the lock would self-deadlock.
  assert_lock_not_held();
  if (!m_initialized.load()) return;

  // See commit_all_tables(): nothing pending means nothing to discard.
  if (!session.has_uncommitted()) return;

  auto guard = get_write_guard();

  // Only the session's own operations change, so there is nothing to
  // publish.
  VictionarySnapshot::for_each_map(
      [&](auto member) { ((*m_snapshot).*member)->rollback(session); });
}

VictionaryClient::Savepoint VictionaryReadView::savepoint_all_tables(
    VictionarySessionRef session) const {
  m_client.assert_read_or_write_lock_held();
  return {.properties = properties().savepoint(session),
          .columns = columns().savepoint(session),
          .sp_params = sp_params().savepoint(session),
          .extensions = extensions().savepoint(session),
          .type_descriptors = type_descriptors().savepoint(session),
          .extension_descriptors = extension_descriptors().savepoint(session),
          .type_contexts = type_contexts().savepoint(session),
          .funcs = funcs().savepoint(session),
          .index_contexts = index_contexts().savepoint(session),
          .custom_indexes = custom_indexes().savepoint(session),
          .custom_index_columns = custom_index_columns().savepoint(session),
          .index_type_descriptors = index_type_descriptors().savepoint(session),
          .index_profile_descriptors =
              index_profile_descriptors().savepoint(session)};
}

void VictionaryWriteGuard::rollback_all_tables_to(
    VictionarySessionRef session,
    const VictionaryClient::Savepoint &savepoint) const {
  m_client.assert_write_lock_held();

  properties().rollback_to(session, savepoint.properties);
  columns().rollback_to(session, savepoint.columns);
  sp_params().rollback_to(session, savepoint.sp_params);
  extensions().rollback_to(session, savepoint.extensions);
  type_descriptors().rollback_to(session, savepoint.type_descriptors);
  extension_descriptors().rollback_to(session, savepoint.extension_descriptors);
  type_contexts().rollback_to(session, savepoint.type_contexts);
  funcs().rollback_to(session, savepoint.funcs);
  index_contexts().rollback_to(session, savepoint.index_contexts);
  custom_indexes().rollback_to(session, savepoint.custom_indexes);
  custom_index_columns().rollback_to(session, savepoint.custom_index_columns);
  index_type_descriptors().rollback_to(session,
                                       savepoint.index_type_descriptors);
  index_profile_descriptors().rollback_to(session,
                                          savepoint.index_profile_descriptors);
}

bool VictionaryClient::write_all_uncommitted_entries(THD *thd) {
  if (!thd) {
    return false;  // No THD, nothing to write
  }

  if (!m_initialized.load()) {
    // If this is called before init(), then there cannot be any uncommitted
    // entries, as the lock is not initialized. This can happen very early on in
    // startup/initialization of the database.
    return false;
  }

  // We do not replicate VillageSQL system table changes. Disable binlogging
  // of the inserts/updates/deletes to system tables, so that they are not
  // replicated in row-based mode. This follows the same pattern as INSTALL
  // PLUGIN (see sql/sql_plugin.cc). Each replica will manage its own metadata
  // based on the DDL statements that are replicated.
  const Disable_binlog_guard binlog_guard(thd);

  // Acquire read lock to access uncommitted entries
  auto guard = get_read_guard();

  bool error = false;

  // Write uncommitted entries for each system table
  if (guard.properties().write_uncommitted_to_table(
          thd, SchemaManager::VILLAGESQL_SCHEMA_NAME,
          SchemaManager::PROPERTIES_TABLE_NAME)) {
    error = true;
  }
  if (guard.columns().write_uncommitted_to_table(
          thd, SchemaManager::VILLAGESQL_SCHEMA_NAME,
          SchemaManager::COLUMNS_TABLE_NAME)) {
    error = true;
  }
  if (guard.sp_params().write_uncommitted_to_table(
          thd, SchemaManager::VILLAGESQL_SCHEMA_NAME,
          SchemaManager::SP_PARAMS_TABLE_NAME)) {
    error = true;
  }
  if (guard.extensions().write_uncommitted_to_table(
          thd, SchemaManager::VILLAGESQL_SCHEMA_NAME,
          SchemaManager::EXTENSIONS_TABLE_NAME)) {
    error = true;
  }
  // custom_indexes must be written before custom_index_columns so the parent
  // row exists when the per-column rows reference it.
  if (guard.custom_indexes().write_uncommitted_to_table(
          thd, SchemaManager::VILLAGESQL_SCHEMA_NAME,
          SchemaManager::INDEXES_TABLE_NAME)) {
    error = true;
  }
  if (guard.custom_index_columns().write_uncommitted_to_table(
          thd, SchemaManager::VILLAGESQL_SCHEMA_NAME,
          SchemaManager::INDEX_COLUMNS_TABLE_NAME)) {
    error = true;
  }

  // Errors are already set by write_uncommitted_to_table and TableTraits
  // functions
  return error;
}

bool VictionaryClient::reload_all_tables(THD *thd) {
  if (should_assert_if_false(!m_initialized.load() && m_initializing.load())) {
    LogVSQL(
        ERROR_LEVEL,
        "VictionaryClient must be initializing when calling reload_all_tables");
    return true;
  }

  LogVSQL(INFORMATION_LEVEL, "Reloading all system table metadata");

  // Acquire write lock for reloading
  auto guard = get_write_guard();
  VictionarySnapshotWriter writer(*this);

  bool error = false;

  // Reload each system table
  if (writer.replace_with_empty(&VictionarySnapshot::m_properties)
          .reload_from_table(thd, SchemaManager::VILLAGESQL_SCHEMA_NAME,
                             SchemaManager::PROPERTIES_TABLE_NAME)) {
    error = true;
  }
  if (writer.replace_with_empty(&VictionarySnapshot::m_extensions)
          .reload_from_table(thd, SchemaManager::VILLAGESQL_SCHEMA_NAME,
                             SchemaManager::EXTENSIONS_TABLE_NAME)) {
    error = true;
  }
  if (reload_ddl_tables_locked(thd, writer)) {
    error = true;
  }

  // As before snapshots, a failed reload leaves what it did load in place:
  // the caller fails startup.
  writer.publish(/*entries_changed=*/true);
  return error;
}

bool VictionaryClient::reload_ddl_tables(THD *thd) {
  if (should_assert_if_false(m_initialized.load())) {
    LogVSQL(ERROR_LEVEL,
            "VictionaryClient must be initialized when calling "
            "reload_ddl_tables");
    return true;
  }

  LogVSQL(INFORMATION_LEVEL, "Reloading DDL system table metadata");

  auto guard = get_write_guard();
  VictionarySnapshotWriter writer(*this);
  const bool error = reload_ddl_tables_locked(thd, writer);
  // See reload_all_tables(): published even after an error.
  writer.publish(/*entries_changed=*/true);
  return error;
}

bool VictionaryClient::reload_ddl_tables_locked(
    THD *thd, VictionarySnapshotWriter &writer) {
  bool error = false;

  if (writer.replace_with_empty(&VictionarySnapshot::m_columns)
          .reload_from_table(thd, SchemaManager::VILLAGESQL_SCHEMA_NAME,
                             SchemaManager::COLUMNS_TABLE_NAME)) {
    error = true;
  }
  if (writer.replace_with_empty(&VictionarySnapshot::m_sp_params)
          .reload_from_table(thd, SchemaManager::VILLAGESQL_SCHEMA_NAME,
                             SchemaManager::SP_PARAMS_TABLE_NAME)) {
    error = true;
  }
  auto &custom_indexes =
      writer.replace_with_empty(&VictionarySnapshot::m_custom_indexes);
  if (custom_indexes.reload_from_table(thd,
                                       SchemaManager::VILLAGESQL_SCHEMA_NAME,
                                       SchemaManager::INDEXES_TABLE_NAME)) {
    error = true;
  }
  // Seed the index_id counter from the maximum existing id so that
  // allocate_index_id() always produces a value greater than any persisted id.
  init_index_id_counter(custom_indexes);
  if (writer.replace_with_empty(&VictionarySnapshot::m_custom_index_columns)
          .reload_from_table(thd, SchemaManager::VILLAGESQL_SCHEMA_NAME,
                             SchemaManager::INDEX_COLUMNS_TABLE_NAME)) {
    error = true;
  }

  return error;
}

std::vector<const IndexEntry *> VictionaryReadView::GetCustomIndexesForTable(
    const std::string &db_name, const std::string &table_name) const {
  if (!m_client.is_initialized()) return {};
  return custom_indexes().get_prefix_committed(
      IndexKeyPrefix(db_name, table_name));
}

std::vector<const IndexColumnEntry *> VictionaryReadView::GetColumnsForIndex(
    uint64_t index_id) const {
  if (!m_client.is_initialized()) return {};
  return custom_index_columns().get_prefix_committed(
      IndexColumnKeyPrefix(index_id));
}

std::vector<const IndexColumnEntry *> VictionaryReadView::GetColumnsForIndex(
    VictionarySessionRef session, uint64_t index_id) const {
  if (!m_client.is_initialized()) return {};
  return custom_index_columns().get_prefix(session,
                                           IndexColumnKeyPrefix(index_id));
}

void VictionaryClient::init_index_id_counter(
    const SystemTableMap<IndexEntry> &custom_indexes) {
  assert_write_lock_held();
  uint64_t max_id = 0;
  for (const IndexEntry *entry : custom_indexes.get_all_committed()) {
    if (entry->index_id > max_id) max_id = entry->index_id;
  }
  m_next_index_id.store(max_id);
  LogVSQL(INFORMATION_LEVEL,
          "Index ID counter initialized to %" PRIu64 " (max existing id)",
          max_id);
}

void VictionaryClient::clear_all_tables() {
  if (!m_initialized.load()) {
    return;
  }

  auto guard = get_write_guard();
  VictionarySnapshotWriter writer(*this);

  VictionarySnapshot::for_each_map(
      [&](auto member) { writer.replace_with_empty(member); });
  writer.publish(/*entries_changed=*/true);

  LogVSQL(INFORMATION_LEVEL, "Cleared all system table metadata");
}

// The writer path of creating a TypeContext or an IndexContext on first use.
// With the writer mutex held, looks key up again in the current snapshot,
// since another writer may have created the context since the caller looked.
// If it is still missing, creates it and publishes a snapshot that has it.
//
// TODO(villagesql-performance): Once readers no longer take the victionary
// lock, the caller's descriptor can come from an older snapshot than the
// current one. Check here that it is still the committed descriptor before
// creating a context that points at it.
template <typename Context, PersistenceMode Mode, typename Descriptor>
static std::shared_ptr<const Context> GetOrCreateContext(
    VictionarySnapshotWriter &writer,
    std::shared_ptr<const SystemTableMap<Context, Mode>> VictionarySnapshot::*
        contexts,
    const typename Context::key_type &key, const Descriptor *descriptor) {
  std::shared_ptr<const Context> existing =
      (writer.next().*contexts)->acquire_client_managed(key);
  if (existing) return existing;

  std::shared_ptr<Context> created =
      TableTraits<Context>::create(key, descriptor);
  if (!created) return nullptr;

  writer.edit(contexts).insert(key.str(), created);
  writer.publish(/*entries_changed=*/false);
  return created;
}

std::shared_ptr<const TypeContext> VictionaryClient::get_or_create_type_context(
    const TypeContextKey &key, const TypeDescriptor *descriptor) {
  VictionarySnapshotWriter writer(*this);
  return GetOrCreateContext(writer, &VictionarySnapshot::m_type_contexts, key,
                            descriptor);
}

std::shared_ptr<const IndexContext>
VictionaryClient::get_or_create_index_context(
    const IndexContextKey &key, const IndexTypeDescriptor *descriptor) {
  VictionarySnapshotWriter writer(*this);
  return GetOrCreateContext(writer, &VictionarySnapshot::m_index_contexts, key,
                            descriptor);
}

// Ties a reference to context to cleanup_scope, as SystemTableMap::acquire()
// does. Returns the context, or nullptr if it is null or on error.
template <typename Context>
static const Context *AcquireForScope(std::shared_ptr<const Context> context,
                                      MEM_ROOT &cleanup_scope) {
  if (!context) return nullptr;

  // Debug flag to skip reference counting (for testing scenarios where
  // we want to simulate missing refcount protection)
  DBUG_EXECUTE_IF("skip_victionary_refcount", return context.get(););

  // Register shared_ptr to release the ref when the MEM_ROOT clears
  const Context *result = context.get();
  if (cleanup_scope.register_cleanup(std::move(context))) {
    return nullptr;
  }
  return result;
}

std::shared_ptr<const TypeContext>
VictionaryWriteGuard::get_or_create_type_context(
    const TypeContextKey &key, const TypeDescriptor *descriptor) {
  // The usual case: the context exists, and there is nothing to write.
  std::shared_ptr<const TypeContext> context =
      type_contexts().acquire_client_managed(key);
  if (context) return context;

  context = m_mutable_client.get_or_create_type_context(key, descriptor);
  // Read the snapshot this call may have published.
  m_snapshot = m_mutable_client.m_snapshot.get();
  return context;
}

const TypeContext *VictionaryWriteGuard::acquire_or_create_type_context(
    const TypeContextKey &key, MEM_ROOT &cleanup_scope,
    const TypeDescriptor *descriptor) {
  return AcquireForScope(get_or_create_type_context(key, descriptor),
                         cleanup_scope);
}

const IndexContext *VictionaryWriteGuard::acquire_or_create_index_context(
    const IndexContextKey &key, MEM_ROOT &cleanup_scope,
    const IndexTypeDescriptor *descriptor) {
  // The usual case: the context exists, and there is nothing to write.
  std::shared_ptr<const IndexContext> context =
      index_contexts().acquire_client_managed(key);
  if (!context) {
    context = m_mutable_client.get_or_create_index_context(key, descriptor);
    // Read the snapshot this call may have published.
    m_snapshot = m_mutable_client.m_snapshot.get();
  }
  return AcquireForScope(std::move(context), cleanup_scope);
}

}  // namespace villagesql
