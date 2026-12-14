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

// The part of the victionary that belongs to one session: the changes the
// session has made and not yet committed. See victionary_client.h for the
// shared, committed part.

#ifndef VILLAGESQL_SCHEMA_VICTIONARY_SESSION_H_
#define VILLAGESQL_SCHEMA_VICTIONARY_SESSION_H_

#include <memory>
#include <tuple>
#include <utility>
#include <vector>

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

namespace villagesql {

// Operation types for pending changes to system tables or extension objects
enum class OperationType {
  INSERT,  // Insert a new row
  UPDATE,  // Update an existing row
  DELETE   // Delete an existing row
};

// Wrapper for a pending operation on a system table entry
//
// Uses shared_ptr<EntryType> to:
// - Avoid requiring copy constructors on EntryType
// - Allow cheap commit (just move the shared_ptr to m_committed)
// - Unify DELETE handling (nullptr entry means delete by key)
template <typename EntryType>
struct PendingOperation {
  using key_type = typename EntryType::key_type;

  OperationType op_type;
  std::shared_ptr<EntryType> entry;  // nullptr for DELETE-by-key

  // For UPDATE operations: the old key if the key changes (e.g., rename)
  // For DELETE operations: the key to delete (when entry is nullptr)
  // TODO(villagesql): maybe adding a DELETE+INSERT would be simpler?
  key_type key;

  PendingOperation() = delete;

  // Constructor for INSERT (no key needed)
  PendingOperation(OperationType type, std::shared_ptr<EntryType> e)
      : op_type(type), entry(std::move(e)), key() {}

  // Constructor for UPDATE (with old key) or DELETE (with key to delete)
  PendingOperation(OperationType type, std::shared_ptr<EntryType> e, key_type k)
      : op_type(type), entry(std::move(e)), key(std::move(k)) {}
};

// One session's uncommitted victionary changes: for each victionary map, the
// operations the session has marked and not yet committed or rolled back, in
// the order it marked them.
//
// Every THD owns at most one (THD::villagesql_victionary_session), created
// when the session first marks a change. Only the thread running the session
// touches it, so it needs no lock. Nothing here depends on THD, so a
// unit test can create one directly and use it where the server passes a THD;
// see VictionarySessionRef.
//
// The operations get here through the Mark* methods of SystemTableMap, and
// leave through its commit(), rollback() and rollback_to().
class VictionarySession {
 public:
  template <typename EntryType>
  using UncommittedList = std::vector<PendingOperation<EntryType>>;

  VictionarySession() = default;

  // Disable copy and move
  VictionarySession(const VictionarySession &) = delete;
  VictionarySession &operator=(const VictionarySession &) = delete;
  VictionarySession(VictionarySession &&) = delete;
  VictionarySession &operator=(VictionarySession &&) = delete;

  // The session's uncommitted operations on the map that holds EntryType.
  // Each map has its own entry type, so the type selects the list.
  template <typename EntryType>
  UncommittedList<EntryType> &uncommitted() {
    return std::get<UncommittedList<EntryType>>(m_uncommitted);
  }
  template <typename EntryType>
  const UncommittedList<EntryType> &uncommitted() const {
    return std::get<UncommittedList<EntryType>>(m_uncommitted);
  }

  // True when the session has an uncommitted operation on any map.
  bool has_uncommitted() const {
    return std::apply(
        [](const auto &...list) { return (... || !list.empty()); },
        m_uncommitted);
  }

  // Discards the session's uncommitted operations on every map.
  void discard_uncommitted() {
    std::apply([](auto &...list) { (list.clear(), ...); }, m_uncommitted);
  }

 private:
  // One list per victionary map. Add a list here when adding a map to
  // VictionaryClient.
  std::tuple<UncommittedList<PropertyEntry>, UncommittedList<ColumnEntry>,
             UncommittedList<SpParamEntry>, UncommittedList<ExtensionEntry>,
             UncommittedList<TypeDescriptor>,
             UncommittedList<ExtensionDescriptor>, UncommittedList<TypeContext>,
             UncommittedList<FuncDescriptor>, UncommittedList<IndexContext>,
             UncommittedList<IndexEntry>, UncommittedList<IndexColumnEntry>,
             UncommittedList<IndexTypeDescriptor>,
             UncommittedList<IndexProfileDescriptor>>
      m_uncommitted;
};

}  // namespace villagesql

#endif  // VILLAGESQL_SCHEMA_VICTIONARY_SESSION_H_
