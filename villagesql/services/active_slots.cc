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

#include "villagesql/services/active_slots.h"

#include <array>
#include <cstdint>
#include <mutex>
#include <ranges>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "villagesql/sdk/include/villagesql/abi/preview/session_var.h"
#include "villagesql/services/preview/session_var.h"

namespace villagesql::services {

namespace {

// One row per active feature, populated in this order and depopulated in
// reverse. Order matters only between features that depend on each other, and
// it is internal to the server, so it can change.
constexpr std::array kActiveSlots{
    ActiveSlot{
        .feature = "session_var",
        .min_protocol = VEF_SESSION_VAR_SLOT_PROTOCOL,
        .request =
            [](const vef_registration_t *reg) -> const vef_slot_header_t * {
          return reg->session_var == nullptr ? nullptr
                                             : &reg->session_var->header;
        },
        .tag = VEF_SLOT_TAG_SESSION_VAR_REQUEST,
        .populate = populate_session_var_request,
        .depopulate = depopulate_session_var_request,
        .depends_on = {},
    },
};

// On failure, the compiler's notes name the active_slot_dependency_error
// function the check reached, which says what is wrong.
static_assert(check_active_slot_dependencies(kActiveSlots) == nullptr,
              "kActiveSlots has a bad dependency");

// Row indexes populated for each loaded registration, in populate order.
std::mutex g_populated_mutex;
std::unordered_map<const vef_registration_t *, std::vector<size_t>> g_populated;

// The request sub-struct for this row, or null when the extension did not ask:
// either it registered at an older protocol, so the slot does not exist, or it
// left the slot null.
const vef_slot_header_t *requested(const ActiveSlot &row,
                                   const vef_registration_t *reg) {
  if (reg->protocol < row.min_protocol) return nullptr;
  return row.request(reg);
}

// Checks that a request sub-struct is the one this row expects. Returns true
// on error and sets error_message.
bool check_header(const ActiveSlot &row, const vef_slot_header_t *config,
                  std::string &error_message) {
  if (config->tag != row.tag) {
    error_message = std::string("request slot for '") + row.feature +
                    "' points to the wrong struct (tag " +
                    std::to_string(config->tag) + ", expected " +
                    std::to_string(row.tag) +
                    "). The extension may have been built against a "
                    "different dev layout";
    return true;
  }
  return false;
}

}  // namespace

std::span<const ActiveSlot> active_slot_table() { return kActiveSlots; }

bool populate_active_slots(const PopulateContext &ctx,
                           const vef_registration_t *reg,
                           std::string &error_message) {
  if (reg == nullptr) return false;

  const std::span<const ActiveSlot> table = active_slot_table();
  std::vector<size_t> done;
  bool failed = false;
  for (size_t i = 0; i < table.size(); ++i) {
    const ActiveSlot &row = table[i];
    const vef_slot_header_t *config = requested(row, reg);
    if (config == nullptr) continue;
    if (check_header(row, config, error_message) ||
        row.populate(ctx, config, error_message)) {
      failed = true;
      break;
    }
    done.push_back(i);
  }

  // Recorded even on failure: the caller's failure path calls
  // depopulate_capabilities(), which undoes these.
  if (!done.empty()) {
    std::lock_guard<std::mutex> lock(g_populated_mutex);
    g_populated[reg] = std::move(done);
  }
  return failed;
}

bool depopulate_active_slots(const DepopulateContext &ctx,
                             const vef_registration_t *reg) {
  std::vector<size_t> done;
  {
    std::lock_guard<std::mutex> lock(g_populated_mutex);
    auto it = g_populated.find(reg);
    if (it == g_populated.end()) return false;
    done = std::move(it->second);
    g_populated.erase(it);
  }

  // Keep going after a failure, so every feature releases what it can.
  const std::span<const ActiveSlot> table = active_slot_table();
  bool unreleased = false;
  for (size_t i : std::views::reverse(done)) {
    const ActiveSlot &row = table[i];
    if (row.depopulate(ctx, requested(row, reg))) unreleased = true;
  }
  return unreleased;
}

}  // namespace villagesql::services
