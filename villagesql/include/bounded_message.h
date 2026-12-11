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

// Helpers for building error and log messages that must fit a fixed-size
// buffer. my_error() and villagesql_error() format into a MYSQL_ERRMSG_SIZE
// buffer and silently cut anything longer. A list of names, or one name an
// extension supplied, can be long enough to push the end of a message out of
// that buffer. These helpers shorten the variable part instead, and say so.

#ifndef VILLAGESQL_INCLUDE_BOUNDED_MESSAGE_H_
#define VILLAGESQL_INCLUDE_BOUNDED_MESSAGE_H_

#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

#include "mysql_com.h"

namespace villagesql {

// The longest message my_error() and villagesql_error() keep whole.
inline constexpr size_t kMaxErrorMessageLen = MYSQL_ERRMSG_SIZE - 1;

// Builds head + the names joined with ", " + tail, in at most max_len bytes.
//
// When every name fits, the result is the plain join. Otherwise it lists as
// many leading names as fit and ends the list with ", and N more" (or
// " and N more" after a single name). Names are never cut partway. When not
// even one name fits, the list is "(N not shown)".
//
// The result can exceed max_len in one case: when the room left after head
// and tail is too small even for "(N not shown)". It is kept anyway, so the
// message still says that names were left out. A caller that formats the
// result into a buffer of max_len + 1 bytes then loses the end of the message,
// the tail first, as it would have without this helper. Callers should keep
// head and tail short enough to leave room for the list.
//
// With no names, the result is head + tail.
//
// Example, with head "Ambiguous VDF 'f' - provided by multiple extensions: ":
//   bounded_list_message(head, {"ext_a", "ext_b"}, ".")
//   returns head + "ext_a, ext_b."
std::string bounded_list_message(std::string_view head,
                                 const std::vector<std::string> &names,
                                 std::string_view tail,
                                 size_t max_len = kMaxErrorMessageLen);

// Returns value unchanged when it is at most max_bytes long. Otherwise returns
// its first max_bytes bytes followed by "...". The cut moves back to the start
// of a UTF-8 character, so the result never ends in a partial character.
std::string truncate_for_message(std::string_view value, size_t max_bytes);

}  // namespace villagesql

#endif  // VILLAGESQL_INCLUDE_BOUNDED_MESSAGE_H_
