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
// applies staged operations to any committed map, and on clear() and reload.
// Code that keeps something derived from committed entries past the lock that
// read them records the generation it read under the lock and uses what it
// kept only while the generation is unchanged. Read without any victionary
// lock.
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

  // Disable copy/move
  SystemTableMap(const SystemTableMap &) = delete;
  SystemTableMap &operator=(const SystemTableMap &) = delete;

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
      m_misses++;
      return nullptr;
    }
    m_hits++;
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

  // Acquire an entry, creating it if it doesn't exist.
  // If the entry exists, acquires it with reference counting (like acquire()).
  // If the entry doesn't exist, creates it using TableTraits::create() with the
  // provided arguments, stores it, and then acquires it.
  //
  // The create_args are forwarded to TableTraits<EntryType>::create(key, ...).
  // For example, for TypeContext:
  //   acquire_or_create(key, cleanup_scope, type_entry, type_descriptor)
  //
  // REQUIRES: Caller must hold write lock (needed to potentially insert).
  // Returns: Pointer to the entry, or nullptr on error.
  template <typename... Args>
  const EntryType *acquire_or_create(const typename EntryType::key_type &key,
                                     MEM_ROOT &cleanup_scope,
                                     Args &&...create_args) {
    assert_write_lock_held();

    const std::string key_str = key.str();
    auto it = m_committed.find(key_str);

    if (it == m_committed.end()) {
      // Entry doesn't exist - create it
      auto new_entry = TableTraits<EntryType>::create(
          key, std::forward<Args>(create_args)...);
      if (!new_entry) {
        return nullptr;
      }

      // Store in committed map
      it = m_committed.emplace(key_str, std::move(new_entry)).first;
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

  // Get or create an entry and return a client-managed shared_ptr to it.
  // Creates the entry if it does not exist. Does not register any mem_root
  // cleanup — the caller is responsible for releasing the shared_ptr.
  //
  // REQUIRES: Caller must hold write lock (needed to potentially insert).
  // Returns: shared_ptr to the entry, or empty shared_ptr on OOM (the only
  // possible error — all other preconditions are enforced by assertions).
  template <typename... Args>
  std::shared_ptr<const EntryType> get_or_create_client_managed(
      const typename EntryType::key_type &key, Args &&...create_args) {
    assert_write_lock_held();

    const std::string key_str = key.str();
    auto it = m_committed.find(key_str);

    if (it == m_committed.end()) {
      auto new_entry = TableTraits<EntryType>::create(
          key, std::forward<Args>(create_args)...);
      if (!new_entry) {
        return std::shared_ptr<const EntryType>();
      }
      it = m_committed.emplace(key_str, std::move(new_entry)).first;
    }

    return it->second;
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
  bool MarkForInsertion(VictionarySessionRef session, EntryType &&entry) {
    return add_uncommitted_insert_or_update(session, OperationType::INSERT,
                                            std::move(entry));
  }

  // Mark an entry for update
  // old_key is the key to look up for update (may differ from entry.key() for
  // renames)
  // Pass by value to enable move semantics
  bool MarkForUpdate(VictionarySessionRef session, EntryType &&entry,
                     key_type old_key) {
    return add_uncommitted_insert_or_update(
        session, OperationType::UPDATE, std::move(entry), std::move(old_key));
  }

  // Mark an entry for deletion by key
  // DELETE only needs the key - no entry required
  // Pass by value to enable move semantics
  bool MarkForDeletion(VictionarySessionRef session, key_type key) {
    return add_uncommitted_delete(session, std::move(key));
  }

  // ===== Internal operation tracking =====

 private:
  // Internal: mark INSERT or UPDATE operation
  // For INSERT, key is unused (default empty). For UPDATE, key is the old key.
  // Caller must hold write lock
  bool add_uncommitted_insert_or_update(VictionarySessionRef session,
                                        OperationType op_type,
                                        EntryType &&entry, key_type key = {}) {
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
  bool add_uncommitted_delete(VictionarySessionRef session, key_type key) {
    assert_write_lock_held();

    // entry is nullptr for DELETE-by-key
    session.get_or_create().uncommitted<EntryType>().emplace_back(
        OperationType::DELETE, nullptr, std::move(key));
    return false;
  }

 public:
  // ===== Transaction lifecycle =====

  // Applies the session's uncommitted operations on this map to the
  // committed entries, and empties its list.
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
    BumpVictionaryGeneration();
  }

  // Discards the session's uncommitted operations on this map.
  // Requires write lock
  void rollback(VictionarySessionRef session) {
    assert_write_lock_held();

    if (UncommittedList *list = uncommitted_list(session)) list->clear();
  }

  // Removes the committed entries for which pred returns true. References
  // already handed out keep their entries alive.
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
  void rollback_to(VictionarySessionRef session, SavepointPosition savepoint) {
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
  // sessions and stay with them.
  // Requires write lock
  void clear() {
    assert_write_lock_held();
    m_committed.clear();
    BumpVictionaryGeneration();
  }

  // ===== Table I/O (PERSISTENT mode only) =====
  // These methods are only available when Mode == PersistenceMode::PERSISTENT.
  // For MEMORY_ONLY maps, these methods do not exist (compile error if called).

  // Reload all entries from the backing system table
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
                                  const char *table_name);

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
    uint64_t hits;
    uint64_t misses;
  };

  // Requires read lock
  Stats get_stats() const {
    assert_read_or_write_lock_held();
    return {m_committed.size(), m_hits.load(), m_misses.load()};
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

  // Per-map statistics
  mutable std::atomic<uint64_t> m_hits{0};
  mutable std::atomic<uint64_t> m_misses{0};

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
  VictionaryClient()
      : m_properties(&m_lock),  // Pass lock pointer to map
        m_columns(&m_lock),
        m_sp_params(&m_lock),
        m_extensions(&m_lock),
        m_type_descriptors(&m_lock),
        m_extension_descriptors(&m_lock),
        m_type_contexts(&m_lock),
        m_index_contexts(&m_lock),
        m_funcs(&m_lock),
        m_index_type_descriptors(&m_lock),
        m_index_profile_descriptors(&m_lock),
        m_custom_indexes(&m_lock),
        m_custom_index_columns(&m_lock) {}
  ~VictionaryClient();

  // Disable copy and assignment
  VictionaryClient(const VictionaryClient &) = delete;
  VictionaryClient &operator=(const VictionaryClient &) = delete;

  // Calls fn(table) for every table map, in a fixed order. Commit, rollback
  // and clear use it. Update it when a map is added.
  // TODO(villagesql-general): Use it for savepoint, rollback_to, write and
  // reload too.
  template <typename Fn>
  void for_each_table(Fn &&fn) {
    for_each_table_of(*this, fn);
  }
  template <typename Fn>
  void for_each_table(Fn &&fn) const {
    for_each_table_of(*this, fn);
  }
  // Self is VictionaryClient or const VictionaryClient, so fn gets each map
  // with the matching constness.
  template <typename Self, typename Fn>
  static void for_each_table_of(Self &self, Fn &fn) {
    fn(self.m_properties);
    fn(self.m_columns);
    fn(self.m_sp_params);
    fn(self.m_extensions);
    fn(self.m_type_descriptors);
    fn(self.m_extension_descriptors);
    fn(self.m_type_contexts);
    fn(self.m_funcs);
    fn(self.m_index_contexts);
    fn(self.m_custom_indexes);
    fn(self.m_custom_index_columns);
    fn(self.m_index_type_descriptors);
    fn(self.m_index_profile_descriptors);
  }

  // ===== Queries behind VictionaryReadView and VictionaryWriteGuard =====
  // Callers use the guard methods of the same names, documented there.

  // Requires at least the read lock.
  std::vector<const ColumnEntry *> GetCustomColumnsForTable(
      const std::string &db_name, const std::string &table_name) const;
  std::vector<const SpParamEntry *> GetCustomSpParamsForSP(
      const std::string &db_name, const std::string &sp_name) const;
  std::vector<const IndexEntry *> GetCustomIndexesForTable(
      const std::string &db_name, const std::string &table_name) const;
  std::vector<const IndexColumnEntry *> GetColumnsForIndex(
      uint64_t index_id) const;
  std::vector<const IndexColumnEntry *> GetColumnsForIndex(
      VictionarySessionRef session, uint64_t index_id) const;
  Savepoint savepoint_all_tables(VictionarySessionRef session) const;

  // Requires the write lock.
  void rollback_all_tables_to(VictionarySessionRef session,
                              const Savepoint &savepoint);

  // Reload all tables from their backing system tables, which happens during
  // init(). Returns false on success, true on error.
  bool reload_all_tables(THD *thd);

  // Reload the tables listed at reload_ddl_tables(). Requires the write lock.
  bool reload_ddl_tables_locked(THD *thd);

  // Seed m_next_index_id from the maximum index_id present in m_custom_indexes.
  // Called after m_custom_indexes is loaded in reload_ddl_tables_locked().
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
  void init_index_id_counter();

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

  // Single lock protecting ALL maps. Lock and unlock it only through
  // acquire_read_lock(), acquire_write_lock() and release_lock(), so that
  // the debug ownership tracking below stays accurate.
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

  // Hard-coded map instances - one per system table
  SystemTableMap<PropertyEntry> m_properties;
  SystemTableMap<ColumnEntry> m_columns;
  SystemTableMap<SpParamEntry> m_sp_params;
  SystemTableMap<ExtensionEntry> m_extensions;

  // In-memory descriptor maps (MEMORY_ONLY - no backing table)
  ExtensionObjectMap<TypeDescriptor> m_type_descriptors;
  ExtensionObjectMap<ExtensionDescriptor> m_extension_descriptors;
  ExtensionObjectMap<TypeContext> m_type_contexts;
  ExtensionObjectMap<IndexContext> m_index_contexts;
  ExtensionObjectMap<FuncDescriptor> m_funcs;
  ExtensionObjectMap<IndexTypeDescriptor> m_index_type_descriptors;
  ExtensionObjectMap<IndexProfileDescriptor> m_index_profile_descriptors;

  // Custom index maps
  SystemTableMap<IndexEntry> m_custom_indexes;
  SystemTableMap<IndexColumnEntry> m_custom_index_columns;

  // Server-assigned surrogate key counter for custom_indexes.index_id.
  // Initialized from MAX(index_id) in custom_indexes at startup.
  // allocate_index_id() returns ++m_next_index_id (pre-increment, so first
  // allocation after startup yields max+1).
  std::atomic<uint64_t> m_next_index_id{0};
};

// Read access to the victionary: const views of every map, and the queries
// built on them. It is the base of VictionaryReadGuard and
// VictionaryWriteGuard and cannot be created on its own, so having one proves
// that the lock is held. A function that reads the victionary under a lock its
// caller holds takes a const VictionaryReadView &, which accepts either guard.
//
// Pointers returned through a view are valid only while the guard it belongs
// to is alive. To keep an entry longer, pin it with acquire() or
// acquire_client_managed() on its map.
class VictionaryReadView {
 public:
  const SystemTableMap<PropertyEntry> &properties() const {
    return m_client.m_properties;
  }
  const SystemTableMap<ColumnEntry> &columns() const {
    return m_client.m_columns;
  }
  const SystemTableMap<SpParamEntry> &sp_params() const {
    return m_client.m_sp_params;
  }
  const SystemTableMap<ExtensionEntry> &extensions() const {
    return m_client.m_extensions;
  }
  const ExtensionObjectMap<TypeDescriptor> &type_descriptors() const {
    return m_client.m_type_descriptors;
  }
  const ExtensionObjectMap<ExtensionDescriptor> &extension_descriptors() const {
    return m_client.m_extension_descriptors;
  }
  const ExtensionObjectMap<TypeContext> &type_contexts() const {
    return m_client.m_type_contexts;
  }
  const ExtensionObjectMap<IndexContext> &index_contexts() const {
    return m_client.m_index_contexts;
  }
  const ExtensionObjectMap<FuncDescriptor> &funcs() const {
    return m_client.m_funcs;
  }
  const ExtensionObjectMap<IndexTypeDescriptor> &index_type_descriptors()
      const {
    return m_client.m_index_type_descriptors;
  }
  const ExtensionObjectMap<IndexProfileDescriptor> &index_profile_descriptors()
      const {
    return m_client.m_index_profile_descriptors;
  }
  const SystemTableMap<IndexEntry> &custom_indexes() const {
    return m_client.m_custom_indexes;
  }
  const SystemTableMap<IndexColumnEntry> &custom_index_columns() const {
    return m_client.m_custom_index_columns;
  }

  // ===== Convenience query methods =====

  // Get all custom columns for a table.
  std::vector<const ColumnEntry *> GetCustomColumnsForTable(
      const std::string &db_name, const std::string &table_name) const {
    return m_client.GetCustomColumnsForTable(db_name, table_name);
  }

  // Get all custom SP params for a stored procedure/function.
  std::vector<const SpParamEntry *> GetCustomSpParamsForSP(
      const std::string &db_name, const std::string &sp_name) const {
    return m_client.GetCustomSpParamsForSP(db_name, sp_name);
  }

  // Get all custom indexes for a table.
  std::vector<const IndexEntry *> GetCustomIndexesForTable(
      const std::string &db_name, const std::string &table_name) const {
    return m_client.GetCustomIndexesForTable(db_name, table_name);
  }

  // Get all per-column profile bindings for a custom index.
  std::vector<const IndexColumnEntry *> GetColumnsForIndex(
      uint64_t index_id) const {
    return m_client.GetColumnsForIndex(index_id);
  }

  // Same, but also sees the rows staged (uncommitted) by this session. Use
  // this on DDL paths, where the index and its column bindings are staged
  // together and are not yet committed.
  std::vector<const IndexColumnEntry *> GetColumnsForIndex(
      VictionarySessionRef session, uint64_t index_id) const {
    return m_client.GetColumnsForIndex(session, index_id);
  }

  // The current position in the session's uncommitted entries across all
  // tables. See VictionaryClient::Savepoint.
  VictionaryClient::Savepoint savepoint_all_tables(
      VictionarySessionRef session) const {
    return m_client.savepoint_all_tables(session);
  }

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
};

// Holds the victionary read lock for as long as it lives. Get one from
// VictionaryClient::get_read_guard(); a thread may hold only one guard at a
// time (see VictionaryClient::m_lock).
class VictionaryReadGuard : public VictionaryReadView {
 public:
  ~VictionaryReadGuard() { m_client.release_lock(); }

 private:
  explicit VictionaryReadGuard(const VictionaryClient &client)
      : VictionaryReadView(client) {
    m_client.acquire_read_lock();
  }

  friend class VictionaryClient;
};

// Holds the victionary write lock for as long as it lives. Get one from
// VictionaryClient::get_write_guard(); a thread may hold only one guard at a
// time (see VictionaryClient::m_lock).
//
// Adds write access to what VictionaryReadView offers: the map accessors here
// hide the const ones of the view and return the maps themselves. They are
// const members because the guard is a handle: a function that changes the
// victionary under a lock its caller holds takes a
// const VictionaryWriteGuard &.
class VictionaryWriteGuard : public VictionaryReadView {
 public:
  ~VictionaryWriteGuard() { m_mutable_client.release_lock(); }

  SystemTableMap<PropertyEntry> &properties() const {
    return m_mutable_client.m_properties;
  }
  SystemTableMap<ColumnEntry> &columns() const {
    return m_mutable_client.m_columns;
  }
  SystemTableMap<SpParamEntry> &sp_params() const {
    return m_mutable_client.m_sp_params;
  }
  SystemTableMap<ExtensionEntry> &extensions() const {
    return m_mutable_client.m_extensions;
  }
  ExtensionObjectMap<TypeDescriptor> &type_descriptors() const {
    return m_mutable_client.m_type_descriptors;
  }
  ExtensionObjectMap<ExtensionDescriptor> &extension_descriptors() const {
    return m_mutable_client.m_extension_descriptors;
  }
  ExtensionObjectMap<TypeContext> &type_contexts() const {
    return m_mutable_client.m_type_contexts;
  }
  ExtensionObjectMap<IndexContext> &index_contexts() const {
    return m_mutable_client.m_index_contexts;
  }
  ExtensionObjectMap<FuncDescriptor> &funcs() const {
    return m_mutable_client.m_funcs;
  }
  ExtensionObjectMap<IndexTypeDescriptor> &index_type_descriptors() const {
    return m_mutable_client.m_index_type_descriptors;
  }
  ExtensionObjectMap<IndexProfileDescriptor> &index_profile_descriptors()
      const {
    return m_mutable_client.m_index_profile_descriptors;
  }
  SystemTableMap<IndexEntry> &custom_indexes() const {
    return m_mutable_client.m_custom_indexes;
  }
  SystemTableMap<IndexColumnEntry> &custom_index_columns() const {
    return m_mutable_client.m_custom_index_columns;
  }

  // Discards the entries the session marked after savepoint and keeps the
  // earlier ones. See VictionaryClient::Savepoint.
  void rollback_all_tables_to(
      VictionarySessionRef session,
      const VictionaryClient::Savepoint &savepoint) const {
    m_mutable_client.rollback_all_tables_to(session, savepoint);
  }

 private:
  explicit VictionaryWriteGuard(VictionaryClient &client)
      : VictionaryReadView(client), m_mutable_client(client) {
    m_mutable_client.acquire_write_lock();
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
