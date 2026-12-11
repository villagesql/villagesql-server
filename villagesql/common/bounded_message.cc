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

#include "villagesql/include/bounded_message.h"

namespace villagesql {

namespace {

constexpr std::string_view kSeparator = ", ";
constexpr std::string_view kEllipsis = "...";

// The text that ends a list showing shown_count of the names and leaving out
// omitted_count. Empty when nothing is left out.
std::string omitted_suffix(size_t shown_count, size_t omitted_count) {
  if (omitted_count == 0) return {};
  return std::string(shown_count == 1 ? " and " : ", and ") +
         std::to_string(omitted_count) + " more";
}

// Which names a shortened list shows, and the text that ends it.
struct ListPlan {
  size_t shown_count = 0;
  // Length of the shown names joined with the separator.
  size_t joined_len = 0;
  // ", and N more", "(N not shown)", or empty when every name is shown.
  std::string ending;
};

// Plans the names joined with ", ", shortened to fit budget bytes when needed.
// REQUIRES: names is not empty.
ListPlan plan_list(const std::vector<std::string> &names, size_t budget) {
  const size_t total = names.size();

  size_t full_len = kSeparator.size() * (total - 1);
  for (const auto &name : names) full_len += name.size();
  if (full_len <= budget) return {total, full_len, {}};

  // Find the most leading names that fit together with the suffix that counts
  // the rest. Showing one more name never makes the list shorter while a
  // suffix is still needed, so the first count that does not fit ends the
  // search.
  size_t joined_len = 0;
  ListPlan plan;
  for (size_t count = 1; count < total; ++count) {
    joined_len += (count > 1 ? kSeparator.size() : 0) + names[count - 1].size();
    std::string suffix = omitted_suffix(count, total - count);
    if (joined_len + suffix.size() > budget) break;
    plan = {count, joined_len, std::move(suffix)};
  }

  if (plan.shown_count == 0)
    plan.ending = "(" + std::to_string(total) + " not shown)";
  return plan;
}

}  // namespace

std::string bounded_list_message(std::string_view head,
                                 const std::vector<std::string> &names,
                                 std::string_view tail, size_t max_len) {
  const size_t fixed_len = head.size() + tail.size();
  const size_t budget = max_len > fixed_len ? max_len - fixed_len : 0;
  const ListPlan plan = names.empty() ? ListPlan{} : plan_list(names, budget);

  std::string result;
  result.reserve(fixed_len + plan.joined_len + plan.ending.size());
  result += head;
  for (size_t i = 0; i < plan.shown_count; ++i) {
    if (i > 0) result += kSeparator;
    result += names[i];
  }
  result += plan.ending;
  result += tail;
  return result;
}

std::string truncate_for_message(std::string_view value, size_t max_bytes) {
  if (value.size() <= max_bytes) return std::string(value);

  // A UTF-8 continuation byte has the form 10xxxxxx. Cutting before one would
  // split a character, so move the cut back to the character's first byte.
  size_t cut = max_bytes;
  while (cut > 0 && (static_cast<unsigned char>(value[cut]) & 0xC0) == 0x80) {
    --cut;
  }
  std::string result;
  result.reserve(cut + kEllipsis.size());
  result += value.substr(0, cut);
  result += kEllipsis;
  return result;
}

}  // namespace villagesql
