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

#ifndef VILLAGESQL_SERVICES_ACTIVE_SLOTS_H
#define VILLAGESQL_SERVICES_ACTIVE_SLOTS_H

#include <array>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>

#include "villagesql/sdk/include/villagesql/abi/types.h"
#include "villagesql/services/capability_registry.h"

namespace villagesql::services {

// Active slots: request slots in vef_registration_t that the server acts on.
//
// A passive feature only fills a service slot in vef_register_arg_t. An active
// feature also reads what the extension declared in its request slot and acts
// on it at load (for example, registering variables), then undoes that at
// unload. Each active feature is one row in kActiveSlots (active_slots.cc).
//
// Both functions are called from populate_capabilities() and
// depopulate_capabilities(), so the loader's call sites cover slots and the
// capability registry together.

// One active feature.
struct ActiveSlot {
  // Feature name, for diagnostics and depends_on.
  const char *feature;
  // Protocol that added the request slot: the feature's
  // <FEATURE>_SLOT_PROTOCOL. The field does not exist in a registration built
  // for an older protocol, so it is read only at this protocol or later.
  vef_protocol_t min_protocol;
  // Returns the header of the sub-struct the request slot points to, or null
  // when the extension left the slot empty. Called only once the protocol check
  // has passed.
  const vef_slot_header_t *(*request)(const vef_registration_t *reg);
  // Tag the request sub-struct must carry.
  vef_slot_tag_t tag;
  // Carries out the request, for example by registering the variables it
  // declares. Returns true on error and sets error_message.
  bool (*populate)(const PopulateContext &ctx, const vef_slot_header_t *config,
                   std::string &error_message);
  // Undoes populate. Returns true if something could not be released.
  bool (*depopulate)(const DepopulateContext &ctx,
                     const vef_slot_header_t *config);
  // Features this one relies on, by name. Unused entries are null.
  std::array<const char *, 2> depends_on;
};

// The problems check_active_slot_dependencies() reports, one function each.
//
// They are not constexpr so that a bad kActiveSlots says what is wrong. A
// failed static_assert cannot show the string a constexpr function returned,
// only that the assertion failed. Calling a function that is not constexpr
// during constant evaluation is itself a compile error, and the compiler's
// note names the function and the line that called it. The function name
// therefore carries the message at compile time. At run time, as in the unit
// test, each function simply returns its message.
namespace active_slot_dependency_error {
inline const char *names_unknown_feature() {
  return "a dependency names an unknown feature";
}
inline const char *comes_at_or_after_dependent() {
  return "a dependency comes at or after its dependent";
}
inline const char *released_after_dependent() {
  return "a feature depends on one released after it";
}
}  // namespace active_slot_dependency_error

// Checks the dependencies in an active slot table. Returns null when they are
// valid, or a description of the first problem:
// - Each dependency must name a feature in the table.
// - It must come earlier in the table, so it is populated first and
//   depopulated last.
// - It must not be released later than the feature that relies on it. An
//   unreleased feature may rely on a released one, never the reverse.
//
// On a dev build, a feature released at the dev protocol and an unreleased one
// have the same protocol, so a released feature relying on an unreleased one
// is caught only once the roll moves VEF_PROTOCOL_UNRELEASED past it.
constexpr const char *check_active_slot_dependencies(
    std::span<const ActiveSlot> table) {
  for (size_t i = 0; i < table.size(); ++i) {
    for (const char *dep : table[i].depends_on) {
      if (dep == nullptr) continue;
      size_t j = 0;
      while (j < table.size() &&
             std::string_view(table[j].feature) != std::string_view(dep))
        ++j;
      if (j == table.size())
        return active_slot_dependency_error::names_unknown_feature();
      if (j >= i)
        return active_slot_dependency_error::comes_at_or_after_dependent();
      if (table[j].min_protocol > table[i].min_protocol)
        return active_slot_dependency_error::released_after_dependent();
    }
  }
  return nullptr;
}

// The server's table, in populate order.
std::span<const ActiveSlot> active_slot_table();

// For each request slot the extension filled, in table order, checks the
// sub-struct's tag and calls the row's populate hook, which carries out the
// request (for example, registering the variables the extension declares).
// Returns true on error and sets error_message. The rows populated before the
// failure stay recorded, so the caller's depopulate_capabilities() on its
// failure path undoes them, in reverse order.
bool populate_active_slots(const PopulateContext &ctx,
                           const vef_registration_t *reg,
                           std::string &error_message);

// Undoes what populate_active_slots() did for this registration, in reverse
// order. A registration with nothing populated is a no-op. Returns true if
// something the server still references could not be released, in which case
// the extension's library must stay loaded (see depopulate_capabilities()).
bool depopulate_active_slots(const DepopulateContext &ctx,
                             const vef_registration_t *reg);

}  // namespace villagesql::services

#endif  // VILLAGESQL_SERVICES_ACTIVE_SLOTS_H
