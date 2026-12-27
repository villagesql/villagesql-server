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

// VillageSQL in-memory cache for system tables and extension objects
// (Victionary).
// For adding new system tables, see villagesql/schema/ADDING_SYSTEM_TABLES.md
//
// How the parts fit together:
//
// - The committed state is a VictionarySnapshot: one SystemTableMap per
//   system table or kind of extension object. A snapshot never changes.
// - A reader takes a VictionaryReadGuard, which takes no lock. It reads the
//   snapshot that was published when it was created, for as long as it
//   lives. VictionaryReaderRegistry is what keeps that snapshot alive.
// - A session's own uncommitted changes are in its VictionarySession, on the
//   THD (victionary_session.h). Marking a change touches only that.
// - A writer (VictionarySnapshotWriter, in the .cc) builds the next snapshot
//   from the current one, copying only the maps it changes, and publishes it
//   in one step. COMMIT of a session with uncommitted changes, startup and
//   the first use of a type or index context are the writers. They serialize
//   on one mutex and never wait for readers.
// - A VictionaryWriteGuard keeps writers out while its holder checks the
//   committed state and marks changes.
// - UNINSTALL EXTENSION waits, after its commit, for the readers of older
//   snapshots, and only then unloads the extension's library
//   (VictionaryClient::wait_for_readers_of_older_snapshots()).

#ifndef VILLAGESQL_SCHEMA_VICTIONARY_CLIENT_H_
#define VILLAGESQL_SCHEMA_VICTIONARY_CLIENT_H_

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <vector>

#include "my_alloc.h"
#include "my_base.h"
#include "my_dbug.h"
#include "my_sys.h"
#include "mysqld_error.h"
#include "scope_guard.h"
#include "sql/auth/auth_common.h"
#include "sql/debug_sync.h"
#include "sql/handler.h"
#include "sql/sql_base.h"
#include "sql/sql_class.h"
#include "sql/table.h"
#include "villagesql/include/error.h"
#include "villagesql/schema/descriptor/extension_descriptor.h"
#include "villagesql/schema/descriptor/func_descriptor.h"
#include "villagesql/schema/descriptor/index_context.h"
#include "villagesql/schema/descriptor/index_profile_descriptor.h"
#include "villagesql/schema/descriptor/index_type_descriptor.h"
#include "villagesql/schema/descriptor/type_context.h"
#include "villagesql/schema/descriptor/type_descriptor.h"
#include "villagesql/schema/systable/custom_columns.h"
#include "villagesql/schema/systable/custom_index_columns.h"
#include "villagesql/schema/systable/custom_indexes.h"
#include "villagesql/schema/systable/custom_sp_params.h"
#include "villagesql/schema/systable/extensions.h"
#include "villagesql/schema/systable/properties.h"
#include "villagesql/schema/util.h"
#include "villagesql/schema/victionary_session.h"

// Forward declarations for friend classes
namespace villagesql_unittest {
class VictionaryClientTest;
class CustomIndexesVictionaryTest;
}

namespace villagesql {

// Generation of the committed victionary state. Changes whenever a commit
// applies staged operations to any committed map, and on clear and reload,
// when the snapshot with the changes is published. Creating a TypeContext or
// an IndexContext on first use does not change it.
// Code that keeps something derived from committed entries past the guard
// that read them records the generation of what it read
// (VictionaryReadView::generation()) and uses what it kept only while that is
// still the current generation. Read without any victionary lock.
inline std::atomic<uint64_t> g_victionary_generation{1};

inline uint64_t VictionaryGeneration() {
  return g_victionary_generation.load(std::memory_order_acquire);
}

inline void BumpVictionaryGeneration() {
  g_victionary_generation.fetch_add(1, std::memory_order_acq_rel);
}

// Forward declaration of TableTraits (specialized per entry type)
template <typename EntryType>
struct TableTraits;

// The only way to reach the victionary's maps; defined after
// VictionaryClient, below.
class VictionaryReadView;
class VictionaryReadGuard;
class VictionaryWriteGuard;

// Builds and publishes snapshots; defined in victionary_client.cc.
class VictionarySnapshotWriter;

// Persistence mode for SystemTableMap
// PERSISTENT: Default behavior - loads from and writes to backing system table
// MEMORY_ONLY: Pure in-memory storage - no table I/O, just in-memory objects
enum class PersistenceMode { PERSISTENT, MEMORY_ONLY };

// Names the session an operation acts for, wherever the victionary takes
// one. Server code passes its THD (`thd` or `*thd`), which converts to this
// implicitly; the session's VictionarySession is then the one the THD owns.
// Unit tests have no THD and pass a VictionarySession of their own instead.
//
// A null THD or session means no session: the operation sees only committed
// entries.
class VictionarySessionRef {
 public:
  // Implicit, so that callers pass a THD or a VictionarySession as is.
  VictionarySessionRef(THD *thd) : m_thd(thd) {}
  VictionarySessionRef(THD &thd) : m_thd(&thd) {}
  VictionarySessionRef(VictionarySession *session) : m_session(session) {}
  VictionarySessionRef(VictionarySession &session) : m_session(&session) {}
  VictionarySessionRef(std::nullptr_t) {}

  // The session's uncommitted changes. nullptr when there is no session, or
  // when it is a THD that has never marked a change.
  VictionarySession *get() const {
    if (m_session != nullptr) return m_session;
    if (m_thd != nullptr) return m_thd->villagesql_victionary_session.get();
    return nullptr;
  }

  // The session's uncommitted changes, created on the THD if it has none
  // yet. Requires a session.
  VictionarySession &get_or_create() const {
    if (m_session != nullptr) return *m_session;
    assert(m_thd != nullptr);
    if (m_thd->villagesql_victionary_session == nullptr) {
      m_thd->villagesql_victionary_session =
          std::make_unique<VictionarySession>();
    }
    return *m_thd->villagesql_victionary_session;
  }

  // True when the session has an uncommitted operation on any map. It reads
  // only the session's own state, so it needs no victionary lock.
  bool has_uncommitted() const {
    const VictionarySession *session = get();
    return session != nullptr && session->has_uncommitted();
  }

 private:
  THD *m_thd{nullptr};
  VictionarySession *m_session{nullptr};
};

// Generic map for any VillageSQL system object or table row. Each collection
// (SystemTableMap) internally correspends to a systable (if in PERSISTENT mode)
// or a keyed collection of similarly-typed extension objects (if MEMORY_ONLY
// mode). Maps the key of the system object/table row to an entry representing
// the contents of the row or the object itself. Holds the committed entries.
// A session's uncommitted operations on the map live in that session's
// VictionarySession; the methods here that take a VictionarySessionRef read or
// change them.
//
// A map is one part of a VictionarySnapshot, and does not change once its
// snapshot is published: readers get it const. The methods that change the
// committed entries (commit(), clear(), insert(), erase_committed_if(),
// reload_from_table()) are for the writer, which calls them on a copy of its
// own (clone()) and then publishes that copy in the next snapshot.
// A reader reaches a map through a guard, which keeps the snapshot, and so
// the map and its entries, alive.
//
// Template parameters:
//   EntryType - The entry type (e.g., ColumnEntry)
//   Mode - PersistenceMode::PERSISTENT (default) for normal table I/O,
//          PersistenceMode::MEMORY_ONLY for pure in-memory operation
template <typename EntryType,
          PersistenceMode Mode = PersistenceMode::PERSISTENT>
class SystemTableMap {
 public:
  // Expose the persistence mode for compile-time checks
  static constexpr PersistenceMode persistence_mode = Mode;

  SystemTableMap() = default;

  // No implicit copies: use clone().
  SystemTableMap &operator=(const SystemTableMap &) = delete;

  // A copy that the writer can change and publish in place of this map. The
  // copy shares the entries; only the map of pointers to them is copied.
  std::shared_ptr<SystemTableMap> clone() const {
    return std::shared_ptr<SystemTableMap>(new SystemTableMap(*this));
  }

  // ===== Core lookup operations =====
  // Callers reach a map only through a VictionaryReadGuard or a
  // VictionaryWriteGuard. Pointers to entries are valid while that guard
  // lives.

  // Get entry considering uncommitted operations for this session.
  // Returns the most recent version of the entry (uncommitted if exists, else
  // committed). If the entry is marked for deletion, returns nullptr
  const EntryType *get(VictionarySessionRef session,
                       const std::string &key_str) const {
    // Check if the session has uncommitted operations
    if (const UncommittedList *list = uncommitted_list(session)) {
      // Search through the list of pending operations recording the most
      // recent operation on this key
      const PendingOperation<EntryType> *most_recent_op = nullptr;
      for (const PendingOperation<EntryType> &op : *list) {
        // Get the key for this operation
        // For ops with entry, use entry's key; otherwise use stored key
        const std::string &op_key =
            op.entry ? op.entry->key().str() : op.key.str();
        if (op_key == key_str ||
            (op.op_type == OperationType::UPDATE && op.key.str() == key_str)) {
          most_recent_op = &op;
        }
      }

      // If we found an operation on this key, use it
      if (most_recent_op) {
        if (most_recent_op->op_type == OperationType::DELETE) {
          return nullptr;  // Entry is marked for deletion
        }
        assert(most_recent_op->entry);
        return most_recent_op->entry.get();
      }
    }

    // No uncommitted operations for this key, fall back to committed
    return get_committed(key_str);
  }

  // Ignores any local updates to the system table
  const EntryType *get_committed(
      const typename EntryType::key_type &key) const {
    return get_committed(key.str());
  }

  const EntryType *get_committed(const std::string &key_str) const {
    auto it = m_committed.find(key_str);
    if (it == m_committed.end()) {
      return nullptr;
    }
    return it->second.get();
  }

  // ===== Entry acquisition with reference counting =====

  // Acquire an entry with reference counting tied to a MEM_ROOT's lifecycle.
  // Returns a pointer that remains valid until cleanup_scope is cleared.
  // This allows safe use of the pointer beyond the life of the guard.
  //
  // The returned pointer is kept alive by incrementing the entry's reference
  // count (via shared_ptr copy). When cleanup_scope is cleared, a cleanup
  // callback releases the reference.
  //
  // Returns: Pointer to the entry, or nullptr if not found or on error.
  const EntryType *acquire(const typename EntryType::key_type &key,
                           MEM_ROOT &cleanup_scope) const {
    return acquire(key.str(), cleanup_scope);
  }

  const EntryType *acquire(const std::string &key_str,
                           MEM_ROOT &cleanup_scope) const {
    auto it = m_committed.find(key_str);
    if (it == m_committed.end()) {
      return nullptr;
    }

    // Debug flag to skip reference counting (for testing scenarios where
    // we want to simulate missing refcount protection)
    DBUG_EXECUTE_IF("skip_victionary_refcount", return it->second.get(););

    // Register shared_ptr to release the ref when the MEM_ROOT clears
    if (cleanup_scope.register_cleanup(it->second)) {
      return nullptr;
    }

    return it->second.get();
  }

  // Acquire a shared_ptr to an entry directly (caller manages lifetime).
  // Use this when you need to hold a reference longer than a single query,
  // such as for session-scoped user variables.
  //
  // Returns: shared_ptr to the entry, or empty shared_ptr if not found.
  std::shared_ptr<const EntryType> acquire_client_managed(
      const typename EntryType::key_type &key) const {
    auto it = m_committed.find(key.str());
    if (it == m_committed.end()) {
      return std::shared_ptr<const EntryType>();
    }

    return it->second;
  }

  // Get the reference count for an entry (for testing/debugging).
  // Returns 0 if the entry doesn't exist.
  long get_use_count(const std::string &key_str) const {
    auto it = m_committed.find(key_str);
    if (it == m_committed.end()) {
      return 0;
    }
    return it->second.use_count();
  }

  // Adds an entry to the committed entries, replacing one with the same key.
  // For the writer, on its own copy of the map.
  void insert(std::shared_ptr<EntryType> entry) { put(std::move(entry)); }

  bool has_uncommitted(VictionarySessionRef session) const {
    const UncommittedList *list = uncommitted_list(session);
    return list != nullptr && !list->empty();
  }

  // ===== High-level operation marking APIs =====
  // Each adds an operation to the session's uncommitted operations on this
  // map; the committed entries change when the session commits. They touch
  // only the session's own state.
  // Entry parameters use rvalue references to make ownership transfer explicit.
  // Callers must use std::move() to pass entries.

  using key_type = typename EntryType::key_type;

  // Mark an entry for insertion
  bool MarkForInsertion(VictionarySessionRef session, EntryType &&entry) const {
    return add_uncommitted_insert_or_update(session, OperationType::INSERT,
                                            std::move(entry));
  }

  // Mark an entry for update
  // old_key is the key to look up for update (may differ from entry.key() for
  // renames)
  // Pass by value to enable move semantics
  bool MarkForUpdate(VictionarySessionRef session, EntryType &&entry,
                     key_type old_key) const {
    return add_uncommitted_insert_or_update(
        session, OperationType::UPDATE, std::move(entry), std::move(old_key));
  }

  // Mark an entry for deletion by key
  // DELETE only needs the key - no entry required
  // Pass by value to enable move semantics
  bool MarkForDeletion(VictionarySessionRef session, key_type key) const {
    return add_uncommitted_delete(session, std::move(key));
  }

  // ===== Internal operation tracking =====

 private:
  // Internal: mark INSERT or UPDATE operation
  // For INSERT, key is unused (default empty). For UPDATE, key is the old key.
  bool add_uncommitted_insert_or_update(VictionarySessionRef session,
                                        OperationType op_type,
                                        EntryType &&entry,
                                        key_type key = {}) const {
    assert(op_type == OperationType::INSERT ||
           op_type == OperationType::UPDATE);

    // Create shared_ptr for the entry
    // TODO(villagesql-production): what happens if the underlying allocation
    // fails? It probably throws an exception and crashes, but we should
    // validate that. If that's the behavior, we either need to wrap
    // make_shared<> or else come up with a nothrow alternative that achieves
    // the same result. This would help us more consistently handle OOM
    // conditions.
    auto entry_ptr = std::make_shared<EntryType>(std::move(entry));
    if (should_assert_if_null(entry_ptr)) {
      my_error(ER_OUTOFMEMORY, MYF(ME_FATALERROR), sizeof(EntryType));
      return true;
    }

    session.get_or_create().uncommitted<EntryType>().emplace_back(
        op_type, std::move(entry_ptr), std::move(key));
    return false;
  }

  // Internal: mark DELETE operation (by key, no entry needed)
  bool add_uncommitted_delete(VictionarySessionRef session,
                              key_type key) const {
    // entry is nullptr for DELETE-by-key
    session.get_or_create().uncommitted<EntryType>().emplace_back(
        OperationType::DELETE, nullptr, std::move(key));
    return false;
  }

 public:
  // ===== Transaction lifecycle =====

  // Applies the session's uncommitted operations on this map to the
  // committed entries, and empties its list. For the writer, on its own copy
  // of the map.
  void commit(VictionarySessionRef session) {
    UncommittedList *list = uncommitted_list(session);
    if (list == nullptr || list->empty()) {
      return;  // No uncommitted operations
    }

    // Apply all pending operations to committed map in order
    for (PendingOperation<EntryType> &op : *list) {
      switch (op.op_type) {
        case OperationType::INSERT:
        case OperationType::UPDATE: {
          // For INSERT and UPDATE, add/replace entry in committed map
          assert(op.entry);
          // The entry stays alive in the map, and with it the key it views.
          const std::string_view key = op.entry->key().str();
          put(std::move(op.entry));
          // For UPDATE with key change, also remove old key
          const std::string &old_key = op.key.str();
          if (op.op_type == OperationType::UPDATE && !old_key.empty() &&
              old_key != key) {
            m_committed.erase(old_key);
          }
          break;
        }

        case OperationType::DELETE:
          // For DELETE, remove from committed map using stored key
          m_committed.erase(op.key.str());
          break;
      }
    }

    list->clear();
  }

  // Discards the session's uncommitted operations on this map.
  void rollback(VictionarySessionRef session) const {
    if (UncommittedList *list = uncommitted_list(session)) list->clear();
  }

  // Removes the committed entries for which pred returns true. References
  // already handed out keep their entries alive. For the writer, on its own
  // copy of the map.
  template <typename Pred>
  void erase_committed_if(Pred pred) {
    std::erase_if(m_committed,
                  [&](const auto &item) { return pred(*item.second); });
  }

  // A position in a session's uncommitted operations. rollback_to() discards
  // the operations marked after it and keeps the earlier ones.
  struct SavepointPosition {
    size_t elements;
  };

  SavepointPosition savepoint(VictionarySessionRef session) const {
    const UncommittedList *list = uncommitted_list(session);
    return {list == nullptr ? 0 : list->size()};
  }

  void rollback_to(VictionarySessionRef session,
                   SavepointPosition savepoint) const {
    UncommittedList *list = uncommitted_list(session);
    if (list == nullptr) {
      assert(savepoint.elements == 0);
      return;
    }

    assert(list->size() >= savepoint.elements);
    list->erase(list->begin() + savepoint.elements, list->end());
  }

  // ===== Bulk operations =====

  // Removes every committed entry. Uncommitted operations belong to their
  // sessions and stay with them. For the writer, on its own copy of the map.
  void clear() {
    m_committed.clear();
  }

  // ===== Table I/O (PERSISTENT mode only) =====
  // These methods are only available when Mode == PersistenceMode::PERSISTENT.
  // For MEMORY_ONLY maps, these methods do not exist (compile error if called).

  // Reload all entries from the backing system table. For the writer, on
  // its own copy of the map.
  // Returns false on success, true on error
  template <PersistenceMode M = Mode,
            std::enable_if_t<M == PersistenceMode::PERSISTENT, int> = 0>
  bool reload_from_table(THD *thd, const char *schema_name,
                         const char *table_name);

  // Write this THD's uncommitted operations to the backing system table.
  // They are the session's own, so this reads no map and needs no guard.
  // Returns false on success, true on error
  template <PersistenceMode M = Mode,
            std::enable_if_t<M == PersistenceMode::PERSISTENT, int> = 0>
  static bool write_uncommitted_to_table(THD *thd, const char *schema_name,
                                         const char *table_name);

  // ===== Prefix queries =====
  // These methods use the EntryType's key_prefix_type for type safety.
  // Entry types without key_prefix_type don't support prefix queries.

  // Get all entries matching a prefix
  // WARNING: Returned pointers are only valid while the guard lives
  template <typename T = EntryType>
  std::vector<const EntryType *> get_prefix_committed(
      const typename T::key_prefix_type &prefix) const {
    std::vector<const EntryType *> result;
    const std::string &prefix_str = prefix.str();
    if (prefix_str.empty()) {
      return result;
    }
    std::string upper = prefix_str;
    upper.back() = upper.back() + 1;
    auto it = m_committed.lower_bound(prefix_str);
    while (it != m_committed.end() && it->first < upper) {
      result.push_back(it->second.get());
      ++it;
    }
    return result;
  }

  // Get all entries matching a prefix that are visible to this session:
  // committed entries with the session's uncommitted operations overlaid
  // (inserts add, updates replace, deletes hide). Needed during DDL, where the
  // rows staged by the current statement are not yet committed.
  // WARNING: Returned pointers are only valid while the guard lives
  template <typename T = EntryType>
  std::vector<const EntryType *> get_prefix(
      VictionarySessionRef session,
      const typename T::key_prefix_type &prefix) const {
    const std::string &prefix_str = prefix.str();
    if (prefix_str.empty()) return {};

    const UncommittedList *list = uncommitted_list(session);
    if (list == nullptr || list->empty()) {
      return get_prefix_committed<T>(prefix);
    }

    std::string upper = prefix_str;
    upper.back() = upper.back() + 1;
    auto in_range = [&](const std::string &k) {
      return k >= prefix_str && k < upper;
    };

    // Walk staged ops in order; the most recent op per key wins. A nullptr
    // entry means the key is hidden (DELETE, or the old key of a rename).
    // The keys view the entries and keys of the session's operations and of
    // this map, which outlive this call.
    std::map<std::string_view, const EntryType *> staged;
    for (const PendingOperation<EntryType> &op : *list) {
      if (op.op_type == OperationType::UPDATE) {
        const std::string &old_key = op.key.str();
        if (!old_key.empty() && in_range(old_key)) staged[old_key] = nullptr;
      }
      const std::string &k = op.entry ? op.entry->key().str() : op.key.str();
      if (in_range(k)) staged[k] = op.entry.get();
    }

    std::map<std::string_view, const EntryType *> merged;
    for (auto it = m_committed.lower_bound(prefix_str);
         it != m_committed.end() && it->first < upper; ++it) {
      merged[it->first] = it->second.get();
    }
    for (const auto &[key, entry] : staged) {
      if (entry == nullptr) {
        merged.erase(key);
      } else {
        merged[key] = entry;
      }
    }

    std::vector<const EntryType *> result;
    result.reserve(merged.size());
    for (const auto &[_, entry] : merged) result.push_back(entry);
    return result;
  }

  // Get all committed entries in the map
  // Useful for iterating over all entries (e.g., during startup validation)
  // WARNING: The returned pointers are only valid while the guard lives.
  // The guard must stay alive for the entire duration that the caller uses
  // the returned vector and any dereferenced pointers.
  std::vector<const EntryType *> get_all_committed() const {
    std::vector<const EntryType *> result;
    result.reserve(m_committed.size());

    for (const auto &[_, entry] : m_committed) {
      result.push_back(entry.get());
    }

    return result;
  }

  // Get all entries visible to this session: committed entries with the
  // session's uncommitted operations overlaid (updates replace,
  // inserts add, deletes hide). Useful for iteration in transactions
  // that have already staged mutations and want to see their effective
  // view rather than the committed-only view.
  // WARNING: Same pointer-lifetime rule as get_all_committed.
  std::vector<const EntryType *> get_all(VictionarySessionRef session) const {
    const UncommittedList *list = uncommitted_list(session);
    if (list == nullptr || list->empty()) {
      return get_all_committed();
    }

    // Walk uncommitted ops in order; the most recent op per key wins.
    // Records both the op type and the entry pointer (nullptr for delete).
    // The keys view the entries and keys of the session's operations, which
    // outlive this call.
    std::unordered_map<std::string_view, OperationType> op_by_key;
    std::unordered_map<std::string_view, const EntryType *> entry_by_key;
    for (const PendingOperation<EntryType> &op : *list) {
      const std::string &k = op.entry ? op.entry->key().str() : op.key.str();
      op_by_key[k] = op.op_type;
      entry_by_key[k] = op.entry.get();
    }

    std::vector<const EntryType *> result;
    result.reserve(m_committed.size());

    // Walk committed entries; override or skip based on uncommitted ops.
    for (const auto &[key, entry] : m_committed) {
      auto override_it = op_by_key.find(key);
      if (override_it == op_by_key.end()) {
        result.push_back(entry.get());
      } else if (override_it->second == OperationType::DELETE) {
        // Hidden by a staged delete.
      } else {
        // INSERT or UPDATE: the staged entry replaces the committed one.
        result.push_back(entry_by_key[key]);
      }
    }

    // Add staged inserts whose keys don't appear in committed.
    for (const auto &[key, op_type] : op_by_key) {
      if (op_type != OperationType::INSERT) continue;
      if (m_committed.contains(key)) continue;
      result.push_back(entry_by_key[key]);
    }

    return result;
  }

  // Check if entries exist matching a prefix
  template <typename T = EntryType>
  bool has_prefix_committed(const typename T::key_prefix_type &prefix) const {
    const std::string &prefix_str = prefix.str();
    if (prefix_str.empty()) {
      return false;
    }
    std::string upper = prefix_str;
    upper.back() = upper.back() + 1;
    auto it = m_committed.lower_bound(prefix_str);
    return (it != m_committed.end() && it->first < upper);
  }

  // ===== Statistics =====

  struct Stats {
    size_t committed_entries;
  };

  Stats get_stats() const { return {m_committed.size()}; }

 private:
  using EntryKeyType = typename EntryType::key_type;
  // Each key views the key string inside its own entry, so neither building
  // nor copying the map copies key strings. That holds because an entry does
  // not change once it is in the map, and is only replaced through put().
  using CommittedMap = std::map<std::string_view, std::shared_ptr<EntryType>>;
  using UncommittedList = VictionarySession::UncommittedList<EntryType>;

  CommittedMap m_committed;

  // Adds entry, replacing the one with the same key. The node of a replaced
  // entry is re-keyed to view the new entry's key, since the old entry may be
  // freed with it. One search finds the position, and both inserts are hinted
  // with it, so neither searches again.
  void put(std::shared_ptr<EntryType> entry) {
    const std::string_view key = entry->key().str();
    auto it = m_committed.lower_bound(key);
    if (it == m_committed.end() || it->first != key) {
      m_committed.emplace_hint(it, key, std::move(entry));
      return;
    }
    auto hint = std::next(it);
    auto node = m_committed.extract(it);
    node.key() = key;
    node.mapped() = std::move(entry);
    m_committed.insert(hint, std::move(node));
  }

  // The session's uncommitted operations on this map. nullptr when there is
  // no session or it has never marked a change; the list can also be empty.
  static UncommittedList *uncommitted_list(VictionarySessionRef session) {
    VictionarySession *state = session.get();
    if (state == nullptr) return nullptr;
    return &state->uncommitted<EntryType>();
  }

  // For clone().
  SystemTableMap(const SystemTableMap &) = default;

  // Allow VictionaryClient to access private members for bulk loading
  friend class VictionaryClient;
};

// Convenience alias for in-memory-only extension object maps
template <typename EntryType>
using ExtensionObjectMap =
    SystemTableMap<EntryType, PersistenceMode::MEMORY_ONLY>;

// The committed state of the whole victionary at one moment: every map, and
// the generation their entries belong to.
//
// A snapshot never changes once it is published. A writer builds the next
// one from the current one, with its own copy of each map it changes and the
// other maps shared with the current one, and then publishes it in one step.
// So whoever reads a snapshot sees every map as of the same moment, and what
// it reads stays as it is for as long as the snapshot is kept alive.
//
// Readers take no lock. A reader's guard keeps the snapshot it reads alive,
// and a snapshot that has been replaced is freed once no guard reads it; see
// VictionaryReaderRegistry.
//
// Update this class when a map is added: the accessor, the member, the
// constructor and for_each_map().
class VictionarySnapshot {
 public:
  const SystemTableMap<PropertyEntry> &properties() const {
    return *m_properties;
  }
  const SystemTableMap<ColumnEntry> &columns() const { return *m_columns; }
  const SystemTableMap<SpParamEntry> &sp_params() const { return *m_sp_params; }
  const SystemTableMap<ExtensionEntry> &extensions() const {
    return *m_extensions;
  }
  const ExtensionObjectMap<TypeDescriptor> &type_descriptors() const {
    return *m_type_descriptors;
  }
  const ExtensionObjectMap<ExtensionDescriptor> &extension_descriptors() const {
    return *m_extension_descriptors;
  }
  const ExtensionObjectMap<TypeContext> &type_contexts() const {
    return *m_type_contexts;
  }
  const ExtensionObjectMap<FuncDescriptor> &funcs() const { return *m_funcs; }
  const ExtensionObjectMap<IndexContext> &index_contexts() const {
    return *m_index_contexts;
  }
  const SystemTableMap<IndexEntry> &custom_indexes() const {
    return *m_custom_indexes;
  }
  const SystemTableMap<IndexColumnEntry> &custom_index_columns() const {
    return *m_custom_index_columns;
  }
  const ExtensionObjectMap<IndexTypeDescriptor> &index_type_descriptors()
      const {
    return *m_index_type_descriptors;
  }
  const ExtensionObjectMap<IndexProfileDescriptor> &index_profile_descriptors()
      const {
    return *m_index_profile_descriptors;
  }

  // The victionary generation (see VictionaryGeneration()) that the entries
  // of this snapshot belong to.
  uint64_t generation() const { return m_generation; }

  VictionarySnapshot &operator=(const VictionarySnapshot &) = delete;

 private:
  template <typename Map>
  using MapPtr = std::shared_ptr<const Map>;

  // A snapshot of empty maps.
  VictionarySnapshot()
      : m_properties(std::make_shared<SystemTableMap<PropertyEntry>>()),
        m_columns(std::make_shared<SystemTableMap<ColumnEntry>>()),
        m_sp_params(std::make_shared<SystemTableMap<SpParamEntry>>()),
        m_extensions(std::make_shared<SystemTableMap<ExtensionEntry>>()),
        m_type_descriptors(
            std::make_shared<ExtensionObjectMap<TypeDescriptor>>()),
        m_extension_descriptors(
            std::make_shared<ExtensionObjectMap<ExtensionDescriptor>>()),
        m_type_contexts(std::make_shared<ExtensionObjectMap<TypeContext>>()),
        m_funcs(std::make_shared<ExtensionObjectMap<FuncDescriptor>>()),
        m_index_contexts(std::make_shared<ExtensionObjectMap<IndexContext>>()),
        m_custom_indexes(std::make_shared<SystemTableMap<IndexEntry>>()),
        m_custom_index_columns(
            std::make_shared<SystemTableMap<IndexColumnEntry>>()),
        m_index_type_descriptors(
            std::make_shared<ExtensionObjectMap<IndexTypeDescriptor>>()),
        m_index_profile_descriptors(
            std::make_shared<ExtensionObjectMap<IndexProfileDescriptor>>()) {}

  // The start of the next snapshot: it shares every map with this one.
  VictionarySnapshot(const VictionarySnapshot &) = default;

  // Calls fn(member) for every map, where member is the pointer to the
  // snapshot member that holds the map, in a fixed order.
  template <typename Fn>
  static void for_each_map(Fn &&fn) {
    fn(&VictionarySnapshot::m_properties);
    fn(&VictionarySnapshot::m_columns);
    fn(&VictionarySnapshot::m_sp_params);
    fn(&VictionarySnapshot::m_extensions);
    fn(&VictionarySnapshot::m_type_descriptors);
    fn(&VictionarySnapshot::m_extension_descriptors);
    fn(&VictionarySnapshot::m_type_contexts);
    fn(&VictionarySnapshot::m_funcs);
    fn(&VictionarySnapshot::m_index_contexts);
    fn(&VictionarySnapshot::m_custom_indexes);
    fn(&VictionarySnapshot::m_custom_index_columns);
    fn(&VictionarySnapshot::m_index_type_descriptors);
    fn(&VictionarySnapshot::m_index_profile_descriptors);
  }

  MapPtr<SystemTableMap<PropertyEntry>> m_properties;
  MapPtr<SystemTableMap<ColumnEntry>> m_columns;
  MapPtr<SystemTableMap<SpParamEntry>> m_sp_params;
  MapPtr<SystemTableMap<ExtensionEntry>> m_extensions;
  MapPtr<ExtensionObjectMap<TypeDescriptor>> m_type_descriptors;
  MapPtr<ExtensionObjectMap<ExtensionDescriptor>> m_extension_descriptors;
  MapPtr<ExtensionObjectMap<TypeContext>> m_type_contexts;
  MapPtr<ExtensionObjectMap<FuncDescriptor>> m_funcs;
  MapPtr<ExtensionObjectMap<IndexContext>> m_index_contexts;
  MapPtr<SystemTableMap<IndexEntry>> m_custom_indexes;
  MapPtr<SystemTableMap<IndexColumnEntry>> m_custom_index_columns;
  MapPtr<ExtensionObjectMap<IndexTypeDescriptor>> m_index_type_descriptors;
  MapPtr<ExtensionObjectMap<IndexProfileDescriptor>>
      m_index_profile_descriptors;

  // Set by the writer when it publishes the snapshot.
  uint64_t m_generation{VictionaryGeneration()};

  friend class VictionaryClient;
  friend class VictionarySnapshotWriter;
};

// What every thread is reading: for each thread, the snapshot it reads
// through a read guard, or that it reads none. This is what keeps a snapshot
// alive for its readers, in place of a lock or a reference count that they
// would all write to.
//
// A thread's record is written only by that thread, so beginning and ending
// a read writes no memory that readers share. A reader records the published
// snapshot and then checks that it is still the published one. A writer
// publishes the next snapshot first and looks at the records afterwards, and
// frees a replaced snapshot only when no record names it. So either the
// writer sees the reader's record, or the reader sees the newer snapshot and
// takes that one.
//
// A thread registers its record on its first read and removes it when the
// thread exits.
class VictionaryReaderRegistry {
 private:
  // Begins a read by the calling thread. Returns the snapshot to read, which
  // stays alive until the matching end_read(): the published one, or, when
  // the thread is already reading, the snapshot it is reading.
  static const VictionarySnapshot *begin_read(
      const std::atomic<const VictionarySnapshot *> &published);

  // Ends a read.
  //
  // Returns true if the thread is still reading: it holds an outer read guard,
  // so the snapshot stays in use. Returns false if that was the thread's last
  // read guard: it reads no snapshot now, and the one it read may be freed.
  static bool end_read();

  // True while the calling thread is between begin_read() and end_read().
  static bool is_this_thread_reading();

  // The snapshots that threads are reading at this moment.
  static std::vector<const VictionarySnapshot *> snapshots_being_read();

  friend class VictionaryClient;
  friend class VictionaryReadGuard;
};

// VictionaryClient: In-memory registry of all VillageSQL extension
// objects/system table metadata. This is the authoritative source for system
// table state during server runtime, as well as key VillageSQL extension
// objects.
class VictionaryClient {
 public:
  // Singleton instance
  static VictionaryClient &instance();

  // Initialize the client (called during server startup), and load all records.
  bool init(THD *thd);

  // Reload the tables that DDL writes: custom columns, stored program
  // parameters, custom indexes and their columns. Startup calls this after
  // binlog crash recovery, which can commit DDL that was still prepared when
  // init() read these tables. Returns false on success, true on error.
  bool reload_ddl_tables(THD *thd);

  // Destroy the client (called during server shutdown)
  void destroy();

  // Allocate a unique index_id for a new custom index. The counter is
  // initialized at startup from MAX(index_id) in custom_indexes so the
  // returned value is safe to use as the physical primary key before
  // MarkForInsertion is called. Thread-safe: uses atomic increment.
  uint64_t allocate_index_id() { return ++m_next_index_id; }

  // ===== Transaction lifecycle - operates on ALL tables =====

  // Commit all uncommitted entries across all tables for this transaction.
  // Publishes a snapshot with them, as a writer, unless the session has no
  // uncommitted entries. The caller must not hold a write guard.
  void commit_all_tables(VictionarySessionRef session);

  // Rollback all uncommitted entries across all tables for this transaction.
  // Touches only the session's own state.
  void rollback_all_tables(VictionarySessionRef session);

  // A position in a session's uncommitted entries across all tables, taken
  // with VictionaryReadView::savepoint_all_tables().
  // VictionaryWriteGuard::rollback_all_tables_to() discards the entries marked
  // after it and keeps the earlier ones, so a failed step can be undone
  // without discarding the rest of the transaction.
  struct Savepoint {
    SystemTableMap<PropertyEntry>::SavepointPosition properties;
    SystemTableMap<ColumnEntry>::SavepointPosition columns;
    SystemTableMap<SpParamEntry>::SavepointPosition sp_params;
    SystemTableMap<ExtensionEntry>::SavepointPosition extensions;
    ExtensionObjectMap<TypeDescriptor>::SavepointPosition type_descriptors;
    ExtensionObjectMap<ExtensionDescriptor>::SavepointPosition
        extension_descriptors;
    ExtensionObjectMap<TypeContext>::SavepointPosition type_contexts;
    ExtensionObjectMap<FuncDescriptor>::SavepointPosition funcs;
    ExtensionObjectMap<IndexContext>::SavepointPosition index_contexts;
    SystemTableMap<IndexEntry>::SavepointPosition custom_indexes;
    SystemTableMap<IndexColumnEntry>::SavepointPosition custom_index_columns;
    ExtensionObjectMap<IndexTypeDescriptor>::SavepointPosition
        index_type_descriptors;
    ExtensionObjectMap<IndexProfileDescriptor>::SavepointPosition
        index_profile_descriptors;
  };

  // Write all uncommitted entries to their backing system tables
  // Must be called BEFORE transaction commits so writes are part of txn
  // Returns false on success, true on error
  bool write_all_uncommitted_entries(THD *thd);

  // ===== Global operations =====

  // Clear all tables (mostly for testing)
  void clear_all_tables();

  // ===== Access to the maps =====
  // The maps are reached only through one of these guards. See
  // VictionaryReadGuard and VictionaryWriteGuard, below.
  VictionaryReadGuard get_read_guard();
  VictionaryWriteGuard get_write_guard();

  // A write guard that is granted only once no reader is left on a replaced
  // snapshot, so that the snapshot it reads is the only one alive. Take this
  // one to read entry use counts (get_use_count()): they then count the
  // victionary itself once, and the rest are references held outside it.
  // The caller must not hold a read guard.
  VictionaryWriteGuard get_write_guard_alone();

  // Blocks until no thread still reads a snapshot that was replaced before
  // this call. Call it after committing the removal of entries and before
  // releasing what they point at, such as an extension's library: until it
  // returns, a thread that began reading before the commit can still reach
  // the removed entries. Threads that begin reading later see the snapshot
  // without them.
  // The caller must hold no guard.
  void wait_for_readers_of_older_snapshots();

  // Check if initialized
  bool is_initialized() const { return m_initialized.load(); }

 private:
  VictionaryClient()
      : m_snapshot(new VictionarySnapshot()), m_published(m_snapshot.get()) {}
  ~VictionaryClient();

  // Disable copy and assignment
  VictionaryClient(const VictionaryClient &) = delete;
  VictionaryClient &operator=(const VictionaryClient &) = delete;

  // Returns the TypeContext or IndexContext for key from the current
  // snapshot. If there is none yet, creates it from descriptor and publishes
  // a snapshot that has it, as a writer. Callers use the VictionaryReadGuard
  // methods. Returns nullptr on error, or if descriptor is no longer the
  // committed descriptor.
  std::shared_ptr<const TypeContext> get_or_create_type_context(
      const TypeContextKey &key, const TypeDescriptor *descriptor);
  std::shared_ptr<const IndexContext> get_or_create_index_context(
      const IndexContextKey &key, const IndexTypeDescriptor *descriptor);

  // Reload all tables from their backing system tables, which happens during
  // init(). Returns false on success, true on error.
  bool reload_all_tables(THD *thd);

  // Load the tables listed at reload_ddl_tables() into the snapshot that
  // writer is building, in place of what it has of them.
  bool load_ddl_tables(THD *thd, VictionarySnapshotWriter &writer);

  // Seed m_next_index_id from the maximum index_id present in custom_indexes.
  // Called after custom_indexes is loaded in load_ddl_tables().
  //
  // We manage the counter explicitly rather than using an AUTO_INCREMENT column
  // because index_id must be known before the transaction commits: both
  // custom_indexes and custom_index_columns are staged in memory together and
  // written atomically at commit. With AUTO_INCREMENT the server only assigns
  // the id at ha_write_row() time, so we would have to insert custom_indexes
  // first, read the generated id back from uncommitted storage, and then
  // stage custom_index_columns — adding complexity and a mid-transaction read.
  // Pre-allocating via allocate_index_id() avoids that entirely.
  void init_index_id_counter(const SystemTableMap<IndexEntry> &custom_indexes);

  // Initialize for unit testing without loading from database tables.
  // This only marks the client as initialized.
  // Returns false on success, true on error.
  bool init_for_testing();

  // Friend classes
  friend class villagesql_unittest::VictionaryClientTest;
  friend class villagesql_unittest::CustomIndexesVictionaryTest;
  friend class VictionaryReadView;
  friend class VictionaryReadGuard;
  friend class VictionaryWriteGuard;
  friend class VictionarySnapshotWriter;

  // Guards are for an initialized client, or one that init() is loading.
  void assert_usable() const {
    assert((m_initialized.load() || m_initializing.load()) &&
           "VictionaryClient not initialized or initializing");
  }

  // ===== Writers =====

  // Lock and unlock m_writer_mutex only through these, so that the
  // ownership tracking stays accurate. A thread that already holds the mutex
  // would deadlock, so debug builds reject that.
  void lock_writer() {
    assert_writer_not_held();
    m_writer_mutex.lock();
    t_writer_held = true;
  }

  // Whoever releases the mutex first frees the replaced snapshots that no
  // thread reads any more, including those whose last reader left while the
  // mutex was held (see reclaim_after_read()).
  void unlock_writer();

  // Assert that this thread does not hold the writer mutex: neither a write
  // guard nor a snapshot writer. A no-op in release builds.
  void assert_writer_not_held() const {
    assert(!t_writer_held &&
           "Victionary writer mutex already held by this thread");
  }

  // Locks m_writer_mutex once the published snapshot is the only one alive,
  // waiting for the readers of replaced snapshots. For
  // get_write_guard_alone().
  void lock_writer_alone();

  // Frees the replaced snapshots that no thread reads any more. Requires
  // m_writer_mutex.
  void reclaim_retired_snapshots();

  // Called by a read guard that ends after its snapshot was replaced: frees
  // the replaced snapshots that no thread reads any more. If another thread
  // holds m_writer_mutex, leaves that to it instead: a reader never waits
  // for a writer.
  void reclaim_after_read();

  // Serializes writers: whoever builds the next snapshot holds it from
  // reading the current snapshot until publishing the next one, so that no
  // change is lost between two writers. A write guard holds it too, to keep
  // writers out. Readers never take it. See VictionarySnapshotWriter.
  std::mutex m_writer_mutex;

  // Whether the current thread holds m_writer_mutex. VictionaryClient is a
  // singleton, so per-thread state is enough.
  static inline thread_local bool t_writer_held = false;

  // The published snapshot: the committed state of every map. It is replaced,
  // never changed, by VictionarySnapshotWriter. m_snapshot owns it and is
  // read and written only with m_writer_mutex held. m_published is the same
  // snapshot for readers, who take no lock: see VictionaryReaderRegistry.
  //
  // A snapshot has one owner at a time: m_snapshot while it is published,
  // then its entry in m_retired. Readers keep it alive through the registry,
  // not through ownership.
  std::unique_ptr<const VictionarySnapshot> m_snapshot;
  std::atomic<const VictionarySnapshot *> m_published;

  // The replaced snapshots that a thread may still be reading, oldest first,
  // each with its position in the order of replacement. Each is freed once
  // no thread reads it: by the read guard that was last on it, or by whoever
  // next releases m_writer_mutex. Requires m_writer_mutex.
  struct RetiredSnapshot {
    uint64_t sequence;
    std::unique_ptr<const VictionarySnapshot> snapshot;
  };
  std::vector<RetiredSnapshot> m_retired;
  uint64_t m_retired_count{0};

  // Set by a reader that left a replaced snapshot and could not free it,
  // because another thread held m_writer_mutex. That thread sees it when it
  // releases the mutex. Written only on that rare path.
  std::atomic<bool> m_reclaim_wanted{false};

  std::atomic<bool> m_initialized{false};
  std::atomic<bool> m_initializing{false};

  // Server-assigned surrogate key counter for custom_indexes.index_id.
  // Initialized from MAX(index_id) in custom_indexes at startup.
  // allocate_index_id() returns ++m_next_index_id (pre-increment, so first
  // allocation after startup yields max+1).
  std::atomic<uint64_t> m_next_index_id{0};
};

// Read access to the victionary: the maps of one snapshot, and the queries
// built on them. It is the base of VictionaryReadGuard and
// VictionaryWriteGuard and cannot be created on its own, so having one proves
// that the snapshot is being kept alive. A function that reads the victionary
// through a guard its caller holds takes a const VictionaryReadView &, which
// accepts either guard.
//
// A view reads one snapshot for as long as it lives: what it reads does not
// change, whatever other sessions commit meanwhile.
//
// Every map is const: nothing reached through a view changes the committed
// entries. Marking a change (MarkForInsertion() and the like, on a map) adds
// it to the session's own uncommitted operations, and needs no particular
// guard.
//
// Pointers returned through a view are valid only while the guard it belongs
// to is alive. To keep an entry longer, pin it with acquire() or
// acquire_client_managed() on its map.
class VictionaryReadView {
 public:
  const SystemTableMap<PropertyEntry> &properties() const {
    return m_snapshot->properties();
  }
  const SystemTableMap<ColumnEntry> &columns() const {
    return m_snapshot->columns();
  }
  const SystemTableMap<SpParamEntry> &sp_params() const {
    return m_snapshot->sp_params();
  }
  const SystemTableMap<ExtensionEntry> &extensions() const {
    return m_snapshot->extensions();
  }
  const ExtensionObjectMap<TypeDescriptor> &type_descriptors() const {
    return m_snapshot->type_descriptors();
  }
  const ExtensionObjectMap<ExtensionDescriptor> &extension_descriptors() const {
    return m_snapshot->extension_descriptors();
  }
  const ExtensionObjectMap<TypeContext> &type_contexts() const {
    return m_snapshot->type_contexts();
  }
  const ExtensionObjectMap<IndexContext> &index_contexts() const {
    return m_snapshot->index_contexts();
  }
  const ExtensionObjectMap<FuncDescriptor> &funcs() const {
    return m_snapshot->funcs();
  }
  const ExtensionObjectMap<IndexTypeDescriptor> &index_type_descriptors()
      const {
    return m_snapshot->index_type_descriptors();
  }
  const ExtensionObjectMap<IndexProfileDescriptor> &index_profile_descriptors()
      const {
    return m_snapshot->index_profile_descriptors();
  }
  const SystemTableMap<IndexEntry> &custom_indexes() const {
    return m_snapshot->custom_indexes();
  }
  const SystemTableMap<IndexColumnEntry> &custom_index_columns() const {
    return m_snapshot->custom_index_columns();
  }

  // The victionary generation of the entries this view reads. See
  // VictionaryGeneration().
  uint64_t generation() const { return m_snapshot->generation(); }

  // ===== Convenience query methods =====

  // Get all custom columns for a table.
  std::vector<const ColumnEntry *> GetCustomColumnsForTable(
      const std::string &db_name, const std::string &table_name) const;

  // Get all custom SP params for a stored procedure/function.
  std::vector<const SpParamEntry *> GetCustomSpParamsForSP(
      const std::string &db_name, const std::string &sp_name) const;

  // Get all custom indexes for a table.
  std::vector<const IndexEntry *> GetCustomIndexesForTable(
      const std::string &db_name, const std::string &table_name) const;

  // Get all per-column profile bindings for a custom index.
  std::vector<const IndexColumnEntry *> GetColumnsForIndex(
      uint64_t index_id) const;

  // Same, but also sees the rows staged (uncommitted) by this session. Use
  // this on DDL paths, where the index and its column bindings are staged
  // together and are not yet committed.
  std::vector<const IndexColumnEntry *> GetColumnsForIndex(
      VictionarySessionRef session, uint64_t index_id) const;

  // The current position in the session's uncommitted entries across all
  // tables. See VictionaryClient::Savepoint.
  VictionaryClient::Savepoint savepoint_all_tables(
      VictionarySessionRef session) const;

  // Disable copy and move
  VictionaryReadView(const VictionaryReadView &) = delete;
  VictionaryReadView &operator=(const VictionaryReadView &) = delete;
  VictionaryReadView(VictionaryReadView &&) = delete;
  VictionaryReadView &operator=(VictionaryReadView &&) = delete;

 protected:
  explicit VictionaryReadView(VictionaryClient &client) : m_client(client) {}
  ~VictionaryReadView() = default;

  VictionaryClient &m_client;

  // The snapshot this view reads. The guard sets it, and keeps it alive.
  const VictionarySnapshot *m_snapshot{nullptr};
};

// Reads the victionary without taking a lock. Get one from
// VictionaryClient::get_read_guard().
//
// The guard reads the snapshot that was published when it was created, and
// keeps that snapshot alive for as long as it lives (see
// VictionaryReaderRegistry). A guard created while the thread already holds
// a read guard reads the same snapshot as that one.
//
// Keep a read guard short-lived: it holds no one up while it lives, but
// UNINSTALL EXTENSION waits for the guards that read a snapshot which has
// been replaced.
class VictionaryReadGuard : public VictionaryReadView {
 public:
  ~VictionaryReadGuard() {
    // A snapshot that was replaced while this guard read it is kept for its
    // readers. If this was the last of them, free it now instead of leaving
    // it to the next writer. Nothing in the usual case, where the snapshot
    // is still the published one.
    //
    // The check is a shortcut, not what keeps the snapshot safe: the load may
    // be ordered before end_read() clears the record. If a writer replaces
    // the snapshot just then, each can take the other to be the one that
    // frees it, and the snapshot waits for the next writer. Making that
    // impossible would need a full fence each time a guard ends.
    const bool still_reading = VictionaryReaderRegistry::end_read();
    if (!still_reading &&
        m_snapshot != m_client.m_published.load(std::memory_order_relaxed)) {
      m_client.reclaim_after_read();
    }
  }

  // Acquire the TypeContext for key, creating it from descriptor if it
  // doesn't exist. descriptor must be alive: read through this guard, or
  // acquired earlier. As acquire() on the map, the reference is tied to
  // cleanup_scope: the returned pointer remains valid until cleanup_scope is
  // cleared.
  //
  // An existing context is found in the guard's snapshot, without a lock.
  // Creating one is done as a writer, which publishes a new snapshot; the
  // guard goes on reading its own, so type_contexts() does not show the new
  // context.
  //
  // Returns: Pointer to the entry, or nullptr on error, or if the context
  // doesn't exist and descriptor is no longer the committed descriptor
  // (its extension was uninstalled since the guard was created).
  const TypeContext *acquire_or_create_type_context(
      const TypeContextKey &key, MEM_ROOT &cleanup_scope,
      const TypeDescriptor *descriptor);

  // Same, but returns a client-managed shared_ptr and registers no cleanup:
  // the caller is responsible for releasing the shared_ptr.
  // Returns: shared_ptr to the entry, or empty shared_ptr as above.
  std::shared_ptr<const TypeContext> get_or_create_type_context(
      const TypeContextKey &key, const TypeDescriptor *descriptor);

  // As acquire_or_create_type_context(), for the IndexContext of an index
  // type and the index_contexts() map.
  const IndexContext *acquire_or_create_index_context(
      const IndexContextKey &key, MEM_ROOT &cleanup_scope,
      const IndexTypeDescriptor *descriptor);

 private:
  explicit VictionaryReadGuard(VictionaryClient &client)
      : VictionaryReadView(client) {
    m_client.assert_usable();
    m_snapshot = VictionaryReaderRegistry::begin_read(m_client.m_published);
  }

  friend class VictionaryClient;
};

// Keeps every writer out for as long as it lives: no session commits, and no
// context is created on first use. Get one from
// VictionaryClient::get_write_guard(). A thread may hold only one at a time.
// Readers are not held up, and the guard does not wait for them.
//
// The snapshot it reads is the published one, which stays the published one
// while the guard lives. Older snapshots may still be alive for their
// readers, unless the guard comes from
// VictionaryClient::get_write_guard_alone().
//
// The holder must not do anything that writes to the victionary, such as
// committing or creating a context: that would wait for this guard.
class VictionaryWriteGuard : public VictionaryReadView {
 public:
  ~VictionaryWriteGuard() { m_client.unlock_writer(); }

  // Discards the entries the session marked after savepoint and keeps the
  // earlier ones. See VictionaryClient::Savepoint.
  void rollback_all_tables_to(
      VictionarySessionRef session,
      const VictionaryClient::Savepoint &savepoint) const;

 private:
  // alone: wait until the published snapshot is the only one alive.
  VictionaryWriteGuard(VictionaryClient &client, bool alone)
      : VictionaryReadView(client) {
    m_client.assert_usable();
    if (alone) {
      m_client.lock_writer_alone();
    } else {
      m_client.lock_writer();
    }
    m_snapshot = m_client.m_snapshot.get();
  }

  friend class VictionaryClient;
};

// The guards are neither copyable nor movable; returning one by value relies
// on guaranteed copy elision, so callers can write
// `auto guard = client.get_read_guard();`.
inline VictionaryReadGuard VictionaryClient::get_read_guard() {
  return VictionaryReadGuard(*this);
}

inline VictionaryWriteGuard VictionaryClient::get_write_guard() {
  return VictionaryWriteGuard(*this, /*alone=*/false);
}

inline VictionaryWriteGuard VictionaryClient::get_write_guard_alone() {
  return VictionaryWriteGuard(*this, /*alone=*/true);
}

// ===== Extensions being uninstalled =====

// While an ExtensionClosing object exists, its extension counts as closing.
// UNINSTALL EXTENSION creates one before it reads the use counts of the
// extension's entries, and keeps it until it has committed and unloaded the
// extension, or failed.
//
// Acquire() takes its reference before it checks for a closing extension,
// and the UNINSTALL marks the extension before it reads the use counts. The
// UNINSTALL sets the mark, and the lookup checks it, under one mutex. So
// either the UNINSTALL counts the reference and refuses, or the lookup sees
// the mark, drops the reference and waits for the UNINSTALL to end before it
// looks again.
class ExtensionClosing {
 public:
  explicit ExtensionClosing(std::string extension_name);
  ~ExtensionClosing();

  ExtensionClosing(const ExtensionClosing &) = delete;
  ExtensionClosing &operator=(const ExtensionClosing &) = delete;

 private:
  std::string m_extension_name;
};

// Returns true if an UNINSTALL EXTENSION has marked extension_name closing.
bool IsExtensionClosing(const std::string &extension_name);

// If extension_name is closing, waits until it is not, at most
// lock_wait_timeout seconds. Returns true with an error set if the wait timed
// out or the statement was killed.
bool WaitWhileExtensionClosing(const std::string &extension_name);

// Ties a reference to context to cleanup_scope, as SystemTableMap::acquire()
// does. Returns the context, or nullptr if it is null or on error.
template <typename Context>
const Context *AcquireForScope(std::shared_ptr<const Context> context,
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

// Takes a reference to an entry that a statement uses after its read guard
// ends, and ties it to cleanup_scope. lookup(guard, found) runs under a read
// guard of its own, sets found to the entry or leaves it null, and returns
// true on error. If the entry's extension is closing, drops the reference,
// waits for the UNINSTALL to end and looks again: an entry of an extension
// that is being uninstalled is either counted by the UNINSTALL or not handed
// out.
//
// Must not be called while the thread holds a read guard: the UNINSTALL
// waits for the readers of older snapshots before it ends.
//
// Returns true on error (already reported). Otherwise result is the entry,
// valid until cleanup_scope is cleared, or null if not found.
template <class Entry, class Lookup>
bool Acquire(Lookup lookup, MEM_ROOT &cleanup_scope, const Entry *&result) {
  VictionaryClient &victionary = VictionaryClient::instance();
  result = nullptr;
  for (;;) {
    std::shared_ptr<const Entry> found;
    {
      auto guard = victionary.get_read_guard();
      if (lookup(guard, found)) return true;
    }
    if (found == nullptr) return false;

    DEBUG_SYNC_C("victionary_acquire_before_closing_check");
    const std::string extension_name = found->extension_name();
    if (!IsExtensionClosing(extension_name)) {
      result = AcquireForScope(std::move(found), cleanup_scope);
      if (result != nullptr) return false;
      THD *thd = current_thd;
      if (thd == nullptr || !thd->is_error())
        my_error(ER_OUT_OF_RESOURCES, MYF(0));
      return true;
    }

    found = nullptr;
    if (WaitWhileExtensionClosing(extension_name)) return true;
  }
}

// ===== Helper functions =====

// Find an open table in THD's open_tables list
// Returns nullptr if not found
inline TABLE *find_open_table(THD *thd, const char *schema_name,
                              const char *table_name) {
  if (!thd || !schema_name || !table_name) {
    return nullptr;
  }

  for (TABLE *table = thd->open_tables; table; table = table->next) {
    Table_ref *table_list = table->pos_in_table_list;
    if (table_list && system_name_eq(table_list->db, schema_name) &&
        system_name_eq(table_list->table_name, table_name)) {
      return table;
    }
  }

  return nullptr;  // Not found
}

}  // namespace villagesql

// ===== SystemTableMap template method implementations =====
#include "villagesql/schema/victionary_client-impl.h"

#endif  // VILLAGESQL_SCHEMA_VICTIONARY_CLIENT_H_
