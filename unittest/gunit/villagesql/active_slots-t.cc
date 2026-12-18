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

#include <gtest/gtest.h>

#include <array>

#include "villagesql/services/active_slots.h"

namespace villagesql_unittest {

using villagesql::services::active_slot_table;
using villagesql::services::ActiveSlot;
using villagesql::services::check_active_slot_dependencies;

// A row with only the fields the dependency check reads. Protocols are given
// as numbers so a table can model the state after a roll, when an unreleased
// feature's protocol is above every released one.
constexpr ActiveSlot row(const char *feature, int protocol,
                         std::array<const char *, 2> depends_on = {}) {
  return {.feature = feature,
          .min_protocol = static_cast<vef_protocol_t>(protocol),
          .request = nullptr,
          .tag = VEF_SLOT_TAG_NONE,
          .populate = nullptr,
          .depopulate = nullptr,
          .depends_on = depends_on};
}

TEST(ActiveSlotsTest, ServerTableIsValid) {
  const char *error = check_active_slot_dependencies(active_slot_table());
  EXPECT_EQ(error, nullptr) << error;
}

TEST(ActiveSlotsTest, NoDependencies) {
  constexpr std::array table{row("a", 7), row("b", 8)};
  static_assert(check_active_slot_dependencies(table) == nullptr);
}

TEST(ActiveSlotsTest, UnreleasedMayDependOnReleased) {
  constexpr std::array table{row("released", 7),
                             row("unreleased", 8, {"released"})};
  static_assert(check_active_slot_dependencies(table) == nullptr);
}

TEST(ActiveSlotsTest, SameProtocolMayDependOnEachOther) {
  constexpr std::array table{row("a", 7), row("b", 7, {"a"})};
  static_assert(check_active_slot_dependencies(table) == nullptr);
}

TEST(ActiveSlotsTest, ReleasedMustNotDependOnUnreleased) {
  constexpr std::array table{row("unreleased", 8),
                             row("released", 7, {"unreleased"})};
  EXPECT_STREQ(check_active_slot_dependencies(table),
               "a feature depends on one released after it");
}

TEST(ActiveSlotsTest, DependencyMustComeFirst) {
  constexpr std::array table{row("b", 7, {"a"}), row("a", 7)};
  EXPECT_STREQ(check_active_slot_dependencies(table),
               "a dependency comes at or after its dependent");
}

TEST(ActiveSlotsTest, SelfDependency) {
  constexpr std::array table{row("a", 7, {"a"})};
  EXPECT_STREQ(check_active_slot_dependencies(table),
               "a dependency comes at or after its dependent");
}

TEST(ActiveSlotsTest, UnknownDependency) {
  constexpr std::array table{row("a", 7, {"missing"})};
  EXPECT_STREQ(check_active_slot_dependencies(table),
               "a dependency names an unknown feature");
}

TEST(ActiveSlotsTest, SecondDependencyIsChecked) {
  constexpr std::array table{row("a", 7), row("c", 8), row("b", 7, {"a", "c"})};
  EXPECT_STREQ(check_active_slot_dependencies(table),
               "a feature depends on one released after it");
}

}  // namespace villagesql_unittest
