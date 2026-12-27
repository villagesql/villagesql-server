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
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "my_dbug.h"
#include "my_inttypes.h"
#include "my_sys.h"
#include "scope_guard.h"
#include "sql/current_thd.h"
#include "sql/sql_class.h"
#include "sql/thd_raii.h"
#include "villagesql/include/error.h"
#include "villagesql/schema/schema_manager.h"

namespace villagesql {

namespace {

// What one thread is reading.
struct ReaderRecord {
  // The snapshot the thread reads, or nullptr for none. Written by the
  // thread itself and read by writers.
  std::atomic<const VictionarySnapshot *> reading{nullptr};

  // How many reads the thread has begun and not ended. Only the thread
  // itself uses it.
  unsigned depth{0};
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

const VictionarySnapshot *VictionaryReaderRegistry::begin_read(
    const std::atomic<const VictionarySnapshot *> &published) {
  ReaderRecord &record = ThisThreadReaderRecord();
  if (record.depth++ > 0) {
    // Already reading: stay on that snapshot, which the record keeps alive.
    return record.reading.load(std::memory_order_relaxed);
  }

  // Record the snapshot before using it, then check that it is still the
  // published one. A writer stores the next snapshot before it reads the
  // records, so if the check passes, the writer that replaces this snapshot
  // will see the record and keep the snapshot alive. If it fails, the
  // snapshot may already be freed: take the newer one. The snapshot is not
  // dereferenced until the check has passed. All four accesses must stay
  // sequentially consistent for this to hold.
  const VictionarySnapshot *snapshot = published.load();
  for (;;) {
    record.reading.store(snapshot);
    const VictionarySnapshot *current = published.load();
    if (current == snapshot) return snapshot;
    snapshot = current;
  }
}

bool VictionaryReaderRegistry::end_read() {
  ReaderRecord &record = ThisThreadReaderRecord();
  assert(record.depth > 0);
  if (--record.depth > 0) return true;
  // Release is enough: a writer that sees the cleared record must also see
  // that this thread is done with the snapshot, and nothing more.
  record.reading.store(nullptr, std::memory_order_release);
  return false;
}

bool VictionaryReaderRegistry::is_this_thread_reading() {
  return ThisThreadReaderRecord().depth > 0;
}

std::vector<const VictionarySnapshot *>
VictionaryReaderRegistry::snapshots_being_read() {
  std::vector<const VictionarySnapshot *> result;
  ReaderRecords &all = AllReaderRecords();
  const std::lock_guard<std::mutex> lock(all.mutex);
  for (const ReaderRecord *record : all.records) {
    const VictionarySnapshot *reading = record->reading.load();
    if (reading != nullptr) result.push_back(reading);
  }
  return result;
}

// Builds the next snapshot from the published one and publishes it. This is
// the only way the committed victionary state changes.
//
// A writer holds the writer mutex for as long as it lives, so that it
// starts from the snapshot the previous writer published. Until it
// publishes, nothing it does is visible to anyone else, and a writer that is
// destroyed without publishing changes nothing.
//
// Readers are never held up: they go on reading the snapshot they have, or
// take the published one, which is replaced in one step.
class VictionarySnapshotWriter {
 public:
  explicit VictionarySnapshotWriter(VictionaryClient &client)
      : m_client(client) {
    m_client.lock_writer();
    m_next.reset(new VictionarySnapshot(*m_client.m_snapshot));
  }

  ~VictionarySnapshotWriter() { m_client.unlock_writer(); }

  VictionarySnapshotWriter(const VictionarySnapshotWriter &) = delete;
  VictionarySnapshotWriter &operator=(const VictionarySnapshotWriter &) =
      delete;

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
    std::shared_ptr<Map> empty = std::make_shared<Map>();
    (*m_next).*member = empty;
    return *empty;
  }

  // Makes the next snapshot the published one. entries_changed says whether
  // a committed entry was added, changed or removed, which starts a new
  // victionary generation; creating a context on first use does not.
  // The writer must not be used afterwards.
  void publish(bool entries_changed) {
    // Make room for the replaced snapshot first. If push_back() threw after
    // the swap, the replaced snapshot would be freed while readers may still
    // be on it; if reserve() throws, nothing has changed yet.
    m_client.m_retired.reserve(m_client.m_retired.size() + 1);

    // The generation changes before the snapshot does. Whoever checks what
    // it kept from an older snapshot against the generation then finds it
    // stale no later than the new entries can be read.
    if (entries_changed) BumpVictionaryGeneration();
    m_next->m_generation = VictionaryGeneration();

    std::unique_ptr<const VictionarySnapshot> replaced =
        std::move(m_client.m_snapshot);
    m_client.m_snapshot = std::move(m_next);
    m_client.m_published.store(m_client.m_snapshot.get());

    // A reader may still be on the replaced snapshot. It is freed when this
    // writer releases the mutex if not, and otherwise when its last reader
    // leaves.
    m_client.m_retired.push_back(
        {++m_client.m_retired_count, std::move(replaced)});
  }

 private:
  VictionaryClient &m_client;
  std::unique_ptr<VictionarySnapshot> m_next;
};

// ===== VictionaryClient implementation =====

VictionaryClient &VictionaryClient::instance() {
  static VictionaryClient instance;
  return instance;
}

VictionaryClient::~VictionaryClient() {
  // During program shutdown, logging system may be destroyed
  // So we skip the destroy() call which logs messages
  m_initialized.store(false);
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

void VictionaryClient::reclaim_retired_snapshots() {
  if (m_retired.empty()) return;

  const std::vector<const VictionarySnapshot *> being_read =
      VictionaryReaderRegistry::snapshots_being_read();
  // Dropping the last reference frees the snapshot, with the maps and the
  // entries that only it still holds.
  std::erase_if(m_retired, [&](const RetiredSnapshot &retired) {
    return std::ranges::find(being_read, retired.snapshot.get()) ==
           being_read.end();
  });
}

// How a writer waits for readers to leave replaced snapshots: it looks
// again after this pause. A reader keeps its snapshot only for the life of a
// guard, so the wait is short, and the writers that wait are rare (UNINSTALL
// EXTENSION), so they poll instead of making every reader signal when it
// stops reading.
//
// A writer must not pause with the writer mutex held: a reader that is
// creating a context needs the mutex to finish, and to end its read.
static void PauseForReaders(unsigned attempt) {
  if (attempt < 100) {
    std::this_thread::yield();
  } else {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
}

void VictionaryClient::unlock_writer() {
  assert(t_writer_held && "Releasing a writer mutex this thread does not hold");
  for (;;) {
    m_reclaim_wanted.store(false);
    reclaim_retired_snapshots();
    t_writer_held = false;
    m_writer_mutex.unlock();

    // A reader that left a replaced snapshot while this thread held the
    // mutex could not free it, and may have left after the reclaim above.
    // It set the flag before it tried the mutex, so it is seen here.
    if (!m_reclaim_wanted.load() || !m_writer_mutex.try_lock()) return;
    t_writer_held = true;
  }
}

void VictionaryClient::reclaim_after_read() {
  // This thread holds the mutex itself, as a writer or through a write
  // guard: releasing it reclaims.
  if (t_writer_held) return;

  // The reader has already stopped reading. Ask for a reclaim before trying
  // the mutex: if another thread holds it, that thread sees the request when
  // it releases the mutex, however the two interleave. If the mutex is free,
  // do the reclaim here.
  m_reclaim_wanted.store(true);
  if (!m_writer_mutex.try_lock()) return;
  t_writer_held = true;
  unlock_writer();
}

void VictionaryClient::lock_writer_alone() {
  // This thread's own read would keep its snapshot alive, and the wait would
  // never end if that snapshot has been replaced.
  assert(!VictionaryReaderRegistry::is_this_thread_reading() &&
         "This write guard cannot be taken while holding a read guard");

  for (unsigned attempt = 0;; attempt++) {
    lock_writer();
    reclaim_retired_snapshots();
    if (m_retired.empty()) return;
    unlock_writer();
    PauseForReaders(attempt);
  }
}

void VictionaryClient::wait_for_readers_of_older_snapshots() {
  // As in lock_writer_alone(): the wait would never end.
  assert(!VictionaryReaderRegistry::is_this_thread_reading() &&
         "Cannot wait for readers while holding a read guard");

  // The snapshots replaced so far are the ones to wait for, not those that
  // other writers replace while this one waits.
  uint64_t last_to_wait_for = 0;
  for (unsigned attempt = 0;; attempt++) {
    lock_writer();
    reclaim_retired_snapshots();
    if (attempt == 0) last_to_wait_for = m_retired_count;
    const bool still_read =
        !m_retired.empty() && m_retired.front().sequence <= last_to_wait_for;
    unlock_writer();
    if (!still_read) return;
    // Reached only when there is a reader to wait for, the first time round.
    if (attempt == 0) {
      DEBUG_SYNC_C_IF_THD(current_thd,
                          "villagesql_waiting_for_victionary_readers");
    }
    PauseForReaders(attempt);
  }
}

void VictionaryClient::commit_all_tables(VictionarySessionRef session) {
  // Callers must release a write guard first: becoming a writer below while
  // this thread holds the writer mutex would self-deadlock.
  assert_writer_not_held();
  if (!m_initialized.load()) return;

  // Every transaction commit reaches this point. A session without
  // uncommitted operations has nothing to apply, whatever other sessions have
  // pending, so it takes no lock at all.
  if (!session.has_uncommitted()) return;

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
  if (!m_initialized.load()) return;

  // Only the session's own operations change: nothing that is shared is
  // read or written, so there is nothing to lock or publish.
  if (VictionarySession *state = session.get()) state->clear();
}

VictionaryClient::Savepoint VictionaryReadView::savepoint_all_tables(
    VictionarySessionRef session) const {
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
    // entries. This can happen very early on in startup/initialization of the
    // database.
    return false;
  }

  // We do not replicate VillageSQL system table changes. Disable binlogging
  // of the inserts/updates/deletes to system tables, so that they are not
  // replicated in row-based mode. This follows the same pattern as INSTALL
  // PLUGIN (see sql/sql_plugin.cc). Each replica will manage its own metadata
  // based on the DDL statements that are replicated.
  const Disable_binlog_guard binlog_guard(thd);

  // The uncommitted entries are the session's own, so no guard is needed.
  // custom_indexes must be written before custom_index_columns so the parent
  // row exists when the per-column rows reference it.
  bool error = false;
  error |= SystemTableMap<PropertyEntry>::write_uncommitted_to_table(
      thd, SchemaManager::VILLAGESQL_SCHEMA_NAME,
      SchemaManager::PROPERTIES_TABLE_NAME);
  error |= SystemTableMap<ColumnEntry>::write_uncommitted_to_table(
      thd, SchemaManager::VILLAGESQL_SCHEMA_NAME,
      SchemaManager::COLUMNS_TABLE_NAME);
  error |= SystemTableMap<SpParamEntry>::write_uncommitted_to_table(
      thd, SchemaManager::VILLAGESQL_SCHEMA_NAME,
      SchemaManager::SP_PARAMS_TABLE_NAME);
  error |= SystemTableMap<ExtensionEntry>::write_uncommitted_to_table(
      thd, SchemaManager::VILLAGESQL_SCHEMA_NAME,
      SchemaManager::EXTENSIONS_TABLE_NAME);
  error |= SystemTableMap<IndexEntry>::write_uncommitted_to_table(
      thd, SchemaManager::VILLAGESQL_SCHEMA_NAME,
      SchemaManager::INDEXES_TABLE_NAME);
  error |= SystemTableMap<IndexColumnEntry>::write_uncommitted_to_table(
      thd, SchemaManager::VILLAGESQL_SCHEMA_NAME,
      SchemaManager::INDEX_COLUMNS_TABLE_NAME);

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
  if (load_ddl_tables(thd, writer)) {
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

  VictionarySnapshotWriter writer(*this);
  const bool error = load_ddl_tables(thd, writer);
  // See reload_all_tables(): published even after an error.
  writer.publish(/*entries_changed=*/true);
  return error;
}

bool VictionaryClient::load_ddl_tables(THD *thd,
                                       VictionarySnapshotWriter &writer) {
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
// The caller read descriptor from its own snapshot, which can be older than
// the current one. A context must not point at a descriptor that a commit
// has removed since: that commit has already swept the contexts of the
// descriptors it removed, and would not remove this one. Commits and this
// function are both writers, so the check and the creation cannot be split
// by a commit.
template <typename Context, PersistenceMode ContextMode, typename Descriptor,
          PersistenceMode DescriptorMode>
static std::shared_ptr<const Context> GetOrCreateContext(
    VictionarySnapshotWriter &writer,
    std::shared_ptr<const SystemTableMap<Context, ContextMode>>
        VictionarySnapshot::*contexts,
    std::shared_ptr<const SystemTableMap<Descriptor, DescriptorMode>>
        VictionarySnapshot::*descriptors,
    const typename Context::key_type &key, const Descriptor *descriptor) {
  if (descriptor != nullptr &&
      (writer.next().*descriptors)->get_committed(key.descriptor_key()) !=
          descriptor) {
    LogVSQL(WARNING_LEVEL,
            "Not creating a context for '%s': its descriptor is no longer "
            "committed (the extension was uninstalled)",
            key.str().c_str());
    return nullptr;
  }

  std::shared_ptr<const Context> existing =
      (writer.next().*contexts)->acquire_client_managed(key);
  if (existing) return existing;

  std::shared_ptr<Context> created =
      TableTraits<Context>::create(key, descriptor);
  if (!created) return nullptr;

  assert(created->key().str() == key.str());
  writer.edit(contexts).insert(created);
  writer.publish(/*entries_changed=*/false);
  return created;
}

std::shared_ptr<const TypeContext> VictionaryClient::get_or_create_type_context(
    const TypeContextKey &key, const TypeDescriptor *descriptor) {
  VictionarySnapshotWriter writer(*this);
  return GetOrCreateContext(writer, &VictionarySnapshot::m_type_contexts,
                            &VictionarySnapshot::m_type_descriptors, key,
                            descriptor);
}

std::shared_ptr<const IndexContext>
VictionaryClient::get_or_create_index_context(
    const IndexContextKey &key, const IndexTypeDescriptor *descriptor) {
  VictionarySnapshotWriter writer(*this);
  return GetOrCreateContext(writer, &VictionarySnapshot::m_index_contexts,
                            &VictionarySnapshot::m_index_type_descriptors, key,
                            descriptor);
}

std::shared_ptr<const TypeContext>
VictionaryReadGuard::get_or_create_type_context(
    const TypeContextKey &key, const TypeDescriptor *descriptor) {
  // The usual case: the context exists, and there is nothing to write.
  std::shared_ptr<const TypeContext> context =
      type_contexts().acquire_client_managed(key);
  if (context) return context;

  return m_client.get_or_create_type_context(key, descriptor);
}

const TypeContext *VictionaryReadGuard::acquire_or_create_type_context(
    const TypeContextKey &key, MEM_ROOT &cleanup_scope,
    const TypeDescriptor *descriptor) {
  return AcquireForScope(get_or_create_type_context(key, descriptor),
                         cleanup_scope);
}

const IndexContext *VictionaryReadGuard::acquire_or_create_index_context(
    const IndexContextKey &key, MEM_ROOT &cleanup_scope,
    const IndexTypeDescriptor *descriptor) {
  // The usual case: the context exists, and there is nothing to write.
  std::shared_ptr<const IndexContext> context =
      index_contexts().acquire_client_managed(key);
  if (!context) {
    context = m_client.get_or_create_index_context(key, descriptor);
  }
  return AcquireForScope(std::move(context), cleanup_scope);
}

namespace {

// The extensions that an UNINSTALL EXTENSION has marked closing.
std::mutex g_closing_mutex;
std::condition_variable g_closing_cond;
std::set<std::string> g_closing;

PSI_stage_info stage_waiting_for_extension_uninstall = {
    0, "Waiting for extension uninstall", 0, PSI_DOCUMENT_ME};

}  // namespace

ExtensionClosing::ExtensionClosing(std::string extension_name)
    : m_extension_name(std::move(extension_name)) {
  const std::lock_guard<std::mutex> lock(g_closing_mutex);
  g_closing.insert(m_extension_name);
}

ExtensionClosing::~ExtensionClosing() {
  {
    const std::lock_guard<std::mutex> lock(g_closing_mutex);
    g_closing.erase(m_extension_name);
  }
  g_closing_cond.notify_all();
}

bool IsExtensionClosing(const std::string &extension_name) {
  const std::lock_guard<std::mutex> lock(g_closing_mutex);
  return g_closing.count(extension_name) != 0;
}

bool WaitWhileExtensionClosing(const std::string &extension_name) {
  std::unique_lock<std::mutex> lock(g_closing_mutex);
  if (g_closing.count(extension_name) == 0) return false;

  THD *thd = current_thd;
  if (thd == nullptr) {
    g_closing_cond.wait(lock,
                        [&] { return g_closing.count(extension_name) == 0; });
    return false;
  }
  PSI_stage_info old_stage;
  thd->enter_stage(&stage_waiting_for_extension_uninstall, &old_stage, __func__,
                   __FILE__, __LINE__);
  const auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::seconds(thd->variables.lock_wait_timeout);
  bool error = false;
  // Wakes up now and then to notice a KILL.
  while (g_closing.count(extension_name) != 0) {
    if (thd->killed != THD::NOT_KILLED ||
        std::chrono::steady_clock::now() >= deadline) {
      error = true;
      break;
    }
    g_closing_cond.wait_for(lock, std::chrono::milliseconds(100));
  }
  lock.unlock();
  thd->enter_stage(&old_stage, nullptr, __func__, __FILE__, __LINE__);

  if (error) {
    if (thd->killed != THD::NOT_KILLED)
      thd->send_kill_message();
    else
      my_error(ER_LOCK_WAIT_TIMEOUT, MYF(0));
  }
  return error;
}

}  // namespace villagesql
