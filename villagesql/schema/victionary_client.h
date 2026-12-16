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

#ifndef VILLAGESQL_SCHEMA_VICTIONARY_CLIENT_H_
#define VILLAGESQL_SCHEMA_VICTIONARY_CLIENT_H_

#include <atomic>
#include <cassert>
#include <cstddef>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <type_traits>
#include <vector>

#include "my_alloc.h"
#include "my_base.h"
#include "mysql/psi/mysql_rwlock.h"
#include "scope_guard.h"  // create_scope_guard
#include "sql/auth/auth_common.h"
#include "sql/auth/sql_security_ctx.h"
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
// Note: All methods assume caller holds VictionaryClient's lock, including
// those that only touch the session's own operations.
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

  // Constructor takes pointer to parent's lock for assertions
  explicit SystemTableMap(mysql_rwlock_t *lock) : m_parent_lock(lock) {}

  // No implicit copies: use clone().
  SystemTableMap &operator=(const SystemTableMap &) = delete;

  // A copy that the writer can change and publish in place of this map. The
  // copy shares the entries; only the map of pointers to them is copied.
  std::shared_ptr<SystemTableMap> clone() const {
    return std::shared_ptr<SystemTableMap>(new SystemTableMap(*this));
  }

  // ===== Core lookup operations =====
  // Note: Caller must hold VictionaryClient lock. Callers reach a map only
  // through a VictionaryReadGuard or a VictionaryWriteGuard, which holds it.

  // Get entry considering uncommitted operations for this session.
  // Returns the most recent version of the entry (uncommitted if exists, else
  // committed). If the entry is marked for deletion, returns nullptr
  // Requires >=read lock
  const EntryType *get(VictionarySessionRef session,
                       const std::string &key_str) const {
    assert_read_or_write_lock_held();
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
  // Requires >=read lock
  const EntryType *get_committed(
      const typename EntryType::key_type &key) const {
    return get_committed(key.str());
  }

  const EntryType *get_committed(const std::string &key_str) const {
    assert_read_or_write_lock_held();
    auto it = m_committed.find(key_str);
    if (it == m_committed.end()) {
      return nullptr;
    }
    return it->second.get();
  }

  // ===== Entry acquisition with reference counting =====

  // Acquire an entry with reference counting tied to a MEM_ROOT's lifecycle.
  // Returns a pointer that remains valid until cleanup_scope is cleared.
  // This allows safe use of the pointer beyond the VictionaryClient lock scope.
  //
  // The returned pointer is kept alive by incrementing the entry's reference
  // count (via shared_ptr copy). When cleanup_scope is cleared, a cleanup
  // callback releases the reference.
  //
  // REQUIRES: Caller must hold at least read lock.
  // Returns: Pointer to the entry, or nullptr if not found or on error.
  const EntryType *acquire(const typename EntryType::key_type &key,
                           MEM_ROOT &cleanup_scope) const {
    return acquire(key.str(), cleanup_scope);
  }

  const EntryType *acquire(const std::string &key_str,
                           MEM_ROOT &cleanup_scope) const {
    assert_read_or_write_lock_held();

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
  // REQUIRES: Caller must hold at least read lock.
  // Returns: shared_ptr to the entry, or empty shared_ptr if not found.
  std::shared_ptr<const EntryType> acquire_client_managed(
      const typename EntryType::key_type &key) const {
    assert_read_or_write_lock_held();

    auto it = m_committed.find(key.str());
    if (it == m_committed.end()) {
      return std::shared_ptr<const EntryType>();
    }

    return it->second;
  }

  // Get the reference count for an entry (for testing/debugging).
  // Returns 0 if the entry doesn't exist.
  // REQUIRES: Caller must hold at least read lock.
  long get_use_count(const std::string &key_str) const {
    assert_read_or_write_lock_held();
    auto it = m_committed.find(key_str);
    if (it == m_committed.end()) {
      return 0;
    }
    return it->second.use_count();
  }

  // Adds an entry to the committed entries, replacing one with the same key.
  // For the writer, on its own copy of the map.
  // Requires write lock
  void insert(const std::string &key_str, std::shared_ptr<EntryType> entry) {
    assert_write_lock_held();
    m_committed[key_str] = std::move(entry);
  }

  bool has_uncommitted(VictionarySessionRef session) const {
    assert_read_or_write_lock_held();
    const UncommittedList *list = uncommitted_list(session);
    return list != nullptr && !list->empty();
  }

  // ===== High-level operation marking APIs =====
  // Each adds an operation to the session's uncommitted operations on this
  // map; the committed entries change when the session commits.
  // REQUIRES: Caller must hold write lock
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
  // Caller must hold write lock
  bool add_uncommitted_insert_or_update(VictionarySessionRef session,
                                        OperationType op_type,
                                        EntryType &&entry,
                                        key_type key = {}) const {
    assert_write_lock_held();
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
  // Caller must hold write lock
  bool add_uncommitted_delete(VictionarySessionRef session,
                              key_type key) const {
    assert_write_lock_held();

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
  // Requires write lock
  void commit(VictionarySessionRef session) {
    assert_write_lock_held();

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
          const std::string key = op.entry->key().str();
          m_committed[key] = std::move(op.entry);
          // For UPDATE with key change, also remove old key
          const std::string old_key = op.key.str();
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
  // Requires write lock
  void rollback(VictionarySessionRef session) const {
    assert_write_lock_held();

    if (UncommittedList *list = uncommitted_list(session)) list->clear();
  }

  // Removes the committed entries for which pred returns true. References
  // already handed out keep their entries alive. For the writer, on its own
  // copy of the map.
  // Requires write lock
  template <typename Pred>
  void erase_committed_if(Pred pred) {
    assert_write_lock_held();
    std::erase_if(m_committed,
                  [&](const auto &item) { return pred(*item.second); });
  }

  // A position in a session's uncommitted operations. rollback_to() discards
  // the operations marked after it and keeps the earlier ones.
  struct SavepointPosition {
    size_t elements;
  };

  // Requires read or write lock
  SavepointPosition savepoint(VictionarySessionRef session) const {
    assert_read_or_write_lock_held();
    const UncommittedList *list = uncommitted_list(session);
    return {list == nullptr ? 0 : list->size()};
  }

  // Requires write lock
  void rollback_to(VictionarySessionRef session,
                   SavepointPosition savepoint) const {
    assert_write_lock_held();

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
  // Requires write lock
  void clear() {
    assert_write_lock_held();
    m_committed.clear();
  }

  // ===== Table I/O (PERSISTENT mode only) =====
  // These methods are only available when Mode == PersistenceMode::PERSISTENT.
  // For MEMORY_ONLY maps, these methods do not exist (compile error if called).

  // Reload all entries from the backing system table. For the writer, on
  // its own copy of the map.
  // Caller must hold write lock
  // Returns false on success, true on error
  template <PersistenceMode M = Mode,
            std::enable_if_t<M == PersistenceMode::PERSISTENT, int> = 0>
  bool reload_from_table(THD *thd, const char *schema_name,
                         const char *table_name);

  // Write this THD's uncommitted operations to the backing system table
  // Caller must hold read lock
  // Returns false on success, true on error
  template <PersistenceMode M = Mode,
            std::enable_if_t<M == PersistenceMode::PERSISTENT, int> = 0>
  bool write_uncommitted_to_table(THD *thd, const char *schema_name,
                                  const char *table_name) const;

  // ===== Prefix queries =====
  // These methods use the EntryType's key_prefix_type for type safety.
  // Entry types without key_prefix_type don't support prefix queries.

  // Get all entries matching a prefix
  // REQUIRES: Caller must hold read lock
  // WARNING: Returned pointers are only valid while lock is held
  template <typename T = EntryType>
  std::vector<const EntryType *> get_prefix_committed(
      const typename T::key_prefix_type &prefix) const {
    assert_read_or_write_lock_held();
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
  // REQUIRES: Caller must hold read lock
  // WARNING: Returned pointers are only valid while lock is held
  template <typename T = EntryType>
  std::vector<const EntryType *> get_prefix(
      VictionarySessionRef session,
      const typename T::key_prefix_type &prefix) const {
    assert_read_or_write_lock_held();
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
    std::map<std::string, const EntryType *> staged;
    for (const PendingOperation<EntryType> &op : *list) {
      if (op.op_type == OperationType::UPDATE) {
        const std::string &old_key = op.key.str();
        if (!old_key.empty() && in_range(old_key)) staged[old_key] = nullptr;
      }
      const std::string &k = op.entry ? op.entry->key().str() : op.key.str();
      if (in_range(k)) staged[k] = op.entry.get();
    }

    std::map<std::string, const EntryType *> merged;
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
  // REQUIRES: Caller must hold read lock
  // WARNING: The returned pointers are only valid while the lock is held.
  // The lock must remain held for the entire duration that the caller uses
  // the returned vector and any dereferenced pointers.
  std::vector<const EntryType *> get_all_committed() const {
    assert_read_or_write_lock_held();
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
  // REQUIRES: Caller must hold read lock
  // WARNING: Same pointer-lifetime rule as get_all_committed.
  std::vector<const EntryType *> get_all(VictionarySessionRef session) const {
    assert_read_or_write_lock_held();

    const UncommittedList *list = uncommitted_list(session);
    if (list == nullptr || list->empty()) {
      return get_all_committed();
    }

    // Walk uncommitted ops in order; the most recent op per key wins.
    // Records both the op type and the entry pointer (nullptr for delete).
    std::unordered_map<std::string, OperationType> op_by_key;
    std::unordered_map<std::string, const EntryType *> entry_by_key;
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
  // REQUIRES: Caller must hold read lock
  template <typename T = EntryType>
  bool has_prefix_committed(const typename T::key_prefix_type &prefix) const {
    assert_read_or_write_lock_held();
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

  // Requires read lock
  Stats get_stats() const {
    assert_read_or_write_lock_held();
    return {m_committed.size()};
  }

 private:
  using EntryKeyType = typename EntryType::key_type;
  using CommittedMap = std::map<std::string, std::shared_ptr<EntryType>>;
  using UncommittedList = VictionarySession::UncommittedList<EntryType>;

  CommittedMap m_committed;

  // The session's uncommitted operations on this map. nullptr when there is
  // no session or it has never marked a change; the list can also be empty.
  static UncommittedList *uncommitted_list(VictionarySessionRef session) {
    VictionarySession *state = session.get();
    if (state == nullptr) return nullptr;
    return &state->uncommitted<EntryType>();
  }

  // For clone().
  SystemTableMap(const SystemTableMap &) = default;

  // Pointer to parent's lock for assertions
  mysql_rwlock_t *m_parent_lock;

  // Helpers to assert that lock is held (checked during debug mode)
  // Assert that write lock is held
  void assert_write_lock_held() const {
    assert(m_parent_lock != nullptr &&
           "SystemTableMap used before parent lock was initialized");
    // Try to acquire read lock - should fail if we have write lock
    assert(mysql_rwlock_tryrdlock(m_parent_lock) != 0 &&
           "Write lock not held - able to acquire read lock");
  }

  // Assert that read lock is held (could be read or write)
  void assert_read_or_write_lock_held() const {
    assert(m_parent_lock != nullptr &&
           "SystemTableMap used before parent lock was initialized");
    // Try to acquire write lock - should fail if we have any lock
    assert(mysql_rwlock_trywrlock(m_parent_lock) != 0 &&
           "No lock held - able to acquire write lock");
  }

  // Note: No locks - parent VictionaryClient's lock protects all access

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

  // A snapshot of empty maps. lock is the victionary lock, which the maps
  // check their lock assertions against.
  explicit VictionarySnapshot(mysql_rwlock_t *lock)
      : m_properties(std::make_shared<SystemTableMap<PropertyEntry>>(lock)),
        m_columns(std::make_shared<SystemTableMap<ColumnEntry>>(lock)),
        m_sp_params(std::make_shared<SystemTableMap<SpParamEntry>>(lock)),
        m_extensions(std::make_shared<SystemTableMap<ExtensionEntry>>(lock)),
        m_type_descriptors(
            std::make_shared<ExtensionObjectMap<TypeDescriptor>>(lock)),
        m_extension_descriptors(
            std::make_shared<ExtensionObjectMap<ExtensionDescriptor>>(lock)),
        m_type_contexts(
            std::make_shared<ExtensionObjectMap<TypeContext>>(lock)),
        m_funcs(std::make_shared<ExtensionObjectMap<FuncDescriptor>>(lock)),
        m_index_contexts(
            std::make_shared<ExtensionObjectMap<IndexContext>>(lock)),
        m_custom_indexes(std::make_shared<SystemTableMap<IndexEntry>>(lock)),
        m_custom_index_columns(
            std::make_shared<SystemTableMap<IndexColumnEntry>>(lock)),
        m_index_type_descriptors(
            std::make_shared<ExtensionObjectMap<IndexTypeDescriptor>>(lock)),
        m_index_profile_descriptors(
            std::make_shared<ExtensionObjectMap<IndexProfileDescriptor>>(
                lock)) {}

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

// What every thread is reading: for each thread, the generation of the
// snapshot it reads through a guard, or that it reads none.
//
// A writer that removed entries uses it to wait until no thread can still
// reach them, before it releases what the entries point at; see
// VictionaryClient::wait_for_readers_of_older_snapshots().
//
// A thread's record is written only by that thread, so recording a read
// writes no memory that readers share. A thread registers its record on its
// first read and removes it when the thread exits.
class VictionaryReaderRegistry {
 public:
  // Blocks until no thread is reading a snapshot of a generation older than
  // generation. The calling thread must not be reading.
  static void wait_for_readers_before(uint64_t generation);

 private:
  // Records that the calling thread reads a snapshot of generation, from now
  // until end_read(). A thread reads one snapshot at a time. The guards call
  // these.
  static void begin_read(uint64_t generation);
  static void end_read();

  friend class VictionaryReadGuard;
  friend class VictionaryWriteGuard;
  friend class villagesql_unittest::VictionaryClientTest;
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
  // Takes the write lock, unless the session has no uncommitted entries; the
  // caller must not hold the lock.
  void commit_all_tables(VictionarySessionRef session);

  // Rollback all uncommitted entries across all tables for this transaction.
  // Takes the write lock, unless the session has no uncommitted entries; the
  // caller must not hold the lock.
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
  // The maps are reached only through one of these guards, which holds the
  // lock for as long as it lives. See VictionaryReadGuard and
  // VictionaryWriteGuard, below.
  VictionaryReadGuard get_read_guard() const;
  VictionaryWriteGuard get_write_guard();

  // Blocks until no thread still reads a snapshot older than the current
  // generation. Call it after committing the removal of entries and before
  // releasing what they point at, such as an extension's library: until it
  // returns, a thread that began reading before the commit can still reach
  // the removed entries. Threads that begin reading later see the snapshot
  // without them.
  // The caller must not hold the lock.
  void wait_for_readers_of_older_snapshots();

  // Check if initialized
  bool is_initialized() const { return m_initialized.load(); }

  // The lock assertions below check what the calling thread holds, not
  // whether any thread holds the lock. They are no-ops in release builds.

  // Assert that this thread holds the write lock.
  void assert_write_lock_held() const {
#ifndef NDEBUG
    assert(t_write_held && "Write lock not held by this thread");
#endif
  }

  // Assert that this thread holds the read lock or the write lock.
  void assert_read_or_write_lock_held() const {
#ifndef NDEBUG
    assert((t_write_held || t_read_held) &&
           "Neither read nor write lock held by this thread");
#endif
  }

  // Assert that this thread holds neither the read lock nor the write lock.
  // Use it before taking the lock in a method that callers must not reach
  // while holding it, where re-acquiring would self-deadlock.
  void assert_lock_not_held() const {
#ifndef NDEBUG
    assert(!t_write_held && !t_read_held &&
           "Victionary lock already held by this thread");
#endif
  }

 private:
  // The maps of every snapshot check their lock assertions against m_lock.
  VictionaryClient() : m_snapshot(new VictionarySnapshot(&m_lock)) {}
  ~VictionaryClient();

  // Disable copy and assignment
  VictionaryClient(const VictionaryClient &) = delete;
  VictionaryClient &operator=(const VictionaryClient &) = delete;

  // Returns the TypeContext or IndexContext for key from the current
  // snapshot. If there is none yet, creates it from descriptor and publishes
  // a snapshot that has it. Callers use the VictionaryWriteGuard methods.
  // Requires the write lock. Returns nullptr on error.
  std::shared_ptr<const TypeContext> get_or_create_type_context(
      const TypeContextKey &key, const TypeDescriptor *descriptor);
  std::shared_ptr<const IndexContext> get_or_create_index_context(
      const IndexContextKey &key, const IndexTypeDescriptor *descriptor);

  // Reload all tables from their backing system tables, which happens during
  // init(). Returns false on success, true on error.
  bool reload_all_tables(THD *thd);

  // Reload the tables listed at reload_ddl_tables() into the snapshot that
  // writer is building. Requires the write lock.
  bool reload_ddl_tables_locked(THD *thd, VictionarySnapshotWriter &writer);

  // Seed m_next_index_id from the maximum index_id present in custom_indexes.
  // Called after custom_indexes is loaded in reload_ddl_tables_locked().
  // Requires write lock (already held by reload_ddl_tables_locked).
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
  // This only initializes the lock and marks the client as initialized.
  // Returns false on success, true on error.
  bool init_for_testing();

  // Friend classes
  friend class villagesql_unittest::VictionaryClientTest;
  friend class villagesql_unittest::CustomIndexesVictionaryTest;
  friend class VictionaryReadView;
  friend class VictionaryReadGuard;
  friend class VictionaryWriteGuard;
  friend class VictionarySnapshotWriter;

  // ===== Private locking methods (use the public guards instead) =====
  // Neither acquire method allows the lock to be already held by this thread:
  // see the comment on m_lock.
  void acquire_read_lock() const {
    assert((m_initialized.load() || m_initializing.load()) &&
           "VictionaryClient not initialized or initializing");
    assert_lock_not_held();
    [[maybe_unused]] int result = mysql_rwlock_rdlock(&m_lock);
    assert(result == 0 && "Failed to acquire read lock");
#ifndef NDEBUG
    t_read_held = true;
#endif
  }

  void acquire_write_lock() {
    assert((m_initialized.load() || m_initializing.load()) &&
           "VictionaryClient not initialized or initializing");
    assert_lock_not_held();
    [[maybe_unused]] int result = mysql_rwlock_wrlock(&m_lock);
    assert(result == 0 && "Failed to acquire write lock");
#ifndef NDEBUG
    t_write_held = true;
#endif
  }

  void release_lock() const {
    assert((m_initialized.load() || m_initializing.load()) &&
           "VictionaryClient not initialized or initializing");
#ifndef NDEBUG
    // The acquire methods ensure this thread holds at most one of the two.
    assert((t_write_held || t_read_held) &&
           "Releasing a lock this thread does not hold");
    t_write_held = false;
    t_read_held = false;
#endif
    [[maybe_unused]] int result = mysql_rwlock_unlock(&m_lock);
    assert(result == 0 && "Failed to release lock");
  }

  // Single lock protecting the published snapshot and, with it, ALL maps:
  // a reader holds it for as long as it reads the snapshot, and a writer
  // holds it in write mode to publish the next one. Lock and unlock it only
  // through acquire_read_lock(), acquire_write_lock() and release_lock(), so
  // that the debug ownership tracking below stays accurate.
  //
  // A thread may hold it at most once, in one mode. Taking the write lock
  // while holding any lock deadlocks. Taking a second read lock usually
  // succeeds, but deadlocks if a writer starts waiting between the two
  // reads: the writer waits for the first read lock to be released, and the
  // second read waits behind the writer. Whether that happens depends on the
  // platform's rwlock policy, so debug builds reject both cases.
  mutable mysql_rwlock_t m_lock;

#ifndef NDEBUG
  // What the current thread holds of m_lock, for the lock assertions.
  // VictionaryClient is a singleton, so per-thread state is enough.
  static inline thread_local bool t_read_held = false;
  static inline thread_local bool t_write_held = false;
#endif

  std::atomic<bool> m_initialized{false};
  std::atomic<bool> m_initializing{false};

  // Serializes writers: whoever builds the next snapshot holds it from
  // reading the current snapshot until publishing the next one, so that no
  // change is lost between two writers. See VictionarySnapshotWriter.
  // Taken after m_lock, never before it.
  std::mutex m_writer_mutex;

  // The published snapshot: the committed state of every map. Readers reach
  // it through a guard. Replaced, never changed, by VictionarySnapshotWriter,
  // which holds m_writer_mutex and, in write mode, m_lock.
  std::shared_ptr<const VictionarySnapshot> m_snapshot;

  // Server-assigned surrogate key counter for custom_indexes.index_id.
  // Initialized from MAX(index_id) in custom_indexes at startup.
  // allocate_index_id() returns ++m_next_index_id (pre-increment, so first
  // allocation after startup yields max+1).
  std::atomic<uint64_t> m_next_index_id{0};
};

// Read access to the victionary: the maps of one snapshot, and the queries
// built on them. It is the base of VictionaryReadGuard and
// VictionaryWriteGuard and cannot be created on its own, so having one proves
// that the lock is held. A function that reads the victionary under a lock its
// caller holds takes a const VictionaryReadView &, which accepts either guard.
//
// Every map is const: nothing reached through a view changes the committed
// entries. Marking a change (MarkForInsertion() and the like, on a map) adds
// it to the session's own uncommitted operations.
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
  explicit VictionaryReadView(const VictionaryClient &client)
      : m_client(client) {}
  ~VictionaryReadView() = default;

  const VictionaryClient &m_client;

  // The snapshot this view reads: the published one. The guard sets it once
  // it holds the lock, and the lock is what keeps the snapshot alive, because
  // a snapshot is replaced only under the write lock.
  const VictionarySnapshot *m_snapshot{nullptr};
};

// Holds the victionary read lock for as long as it lives. Get one from
// VictionaryClient::get_read_guard(); a thread may hold only one guard at a
// time (see VictionaryClient::m_lock).
class VictionaryReadGuard : public VictionaryReadView {
 public:
  ~VictionaryReadGuard() {
    VictionaryReaderRegistry::end_read();
    m_client.release_lock();
  }

 private:
  explicit VictionaryReadGuard(const VictionaryClient &client)
      : VictionaryReadView(client) {
    m_client.acquire_read_lock();
    m_snapshot = m_client.m_snapshot.get();
    VictionaryReaderRegistry::begin_read(m_snapshot->generation());
  }

  friend class VictionaryClient;
};

// Holds the victionary write lock for as long as it lives. Get one from
// VictionaryClient::get_write_guard(); a thread may hold only one guard at a
// time (see VictionaryClient::m_lock).
//
// Adds to what VictionaryReadView offers the operations that need the write
// lock: creating a TypeContext or an IndexContext on first use, and rolling
// the session's uncommitted entries back to a savepoint.
class VictionaryWriteGuard : public VictionaryReadView {
 public:
  ~VictionaryWriteGuard() {
    VictionaryReaderRegistry::end_read();
    m_mutable_client.release_lock();
  }

  // Acquire the TypeContext for key, creating it from descriptor if it
  // doesn't exist. As acquire() on the map, the reference is tied to
  // cleanup_scope: the returned pointer remains valid until cleanup_scope is
  // cleared.
  //
  // Creating the context publishes a new snapshot, which this guard reads
  // from then on. Entries read through the guard before stay valid, but a
  // reference to the type_contexts() map itself does not: get it again.
  //
  // Returns: Pointer to the entry, or nullptr on error.
  const TypeContext *acquire_or_create_type_context(
      const TypeContextKey &key, MEM_ROOT &cleanup_scope,
      const TypeDescriptor *descriptor);

  // Same, but returns a client-managed shared_ptr and registers no cleanup:
  // the caller is responsible for releasing the shared_ptr.
  // Returns: shared_ptr to the entry, or empty shared_ptr on error.
  std::shared_ptr<const TypeContext> get_or_create_type_context(
      const TypeContextKey &key, const TypeDescriptor *descriptor);

  // As acquire_or_create_type_context(), for the IndexContext of an index
  // type and the index_contexts() map.
  const IndexContext *acquire_or_create_index_context(
      const IndexContextKey &key, MEM_ROOT &cleanup_scope,
      const IndexTypeDescriptor *descriptor);

  // Discards the entries the session marked after savepoint and keeps the
  // earlier ones. See VictionaryClient::Savepoint.
  void rollback_all_tables_to(
      VictionarySessionRef session,
      const VictionaryClient::Savepoint &savepoint) const;

 private:
  explicit VictionaryWriteGuard(VictionaryClient &client)
      : VictionaryReadView(client), m_mutable_client(client) {
    m_mutable_client.acquire_write_lock();
    m_snapshot = m_mutable_client.m_snapshot.get();
    // A snapshot this guard publishes for a new context has the same
    // generation, so the record stays right for as long as the guard lives.
    VictionaryReaderRegistry::begin_read(m_snapshot->generation());
  }

  // The same client as the view's m_client, for write access.
  VictionaryClient &m_mutable_client;

  friend class VictionaryClient;
};

// The guards are neither copyable nor movable; returning one by value relies
// on guaranteed copy elision, so callers can write
// `auto guard = client.get_read_guard();`.
inline VictionaryReadGuard VictionaryClient::get_read_guard() const {
  return VictionaryReadGuard(*this);
}

inline VictionaryWriteGuard VictionaryClient::get_write_guard() {
  return VictionaryWriteGuard(*this);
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
