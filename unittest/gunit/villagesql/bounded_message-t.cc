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

#include <string>
#include <vector>

#include "villagesql/include/bounded_message.h"

namespace villagesql_unittest {

using villagesql::bounded_list_message;
using villagesql::kMaxErrorMessageLen;
using villagesql::truncate_for_message;

const std::vector<std::string> kNames{"aaaa", "bbbb", "cccc"};

TEST(BoundedListMessageTest, NoNames) {
  EXPECT_EQ("head: .", bounded_list_message("head: ", {}, ".", 100));
}

TEST(BoundedListMessageTest, AllFitWithRoomToSpare) {
  EXPECT_EQ("head: aaaa, bbbb, cccc.",
            bounded_list_message("head: ", kNames, ".", 100));
}

TEST(BoundedListMessageTest, AllFitExactly) {
  // "head: " (6) + "aaaa, bbbb, cccc" (16) + "." (1) = 23.
  EXPECT_EQ("head: aaaa, bbbb, cccc.",
            bounded_list_message("head: ", kNames, ".", 23));
}

TEST(BoundedListMessageTest, TailIsKeptWhenListIsShortened) {
  // A budget of 22 leaves 15 bytes for the list. "aaaa and 2 more" is 15.
  EXPECT_EQ("head: aaaa and 2 more.",
            bounded_list_message("head: ", kNames, ".", 22));
}

TEST(BoundedListMessageTest, SeveralShownUseSerialComma) {
  const std::vector<std::string> names{"aaaa", "bbbb", "cccc", "dddd", "eeee"};
  // "aaaa, bbbb, and 3 more" is 22 bytes.
  EXPECT_EQ("aaaa, bbbb, and 3 more", bounded_list_message("", names, "", 22));
}

TEST(BoundedListMessageTest, NoNameFits) {
  // A max of 21 leaves 14 bytes for the list: room for "(3 not shown)" (13),
  // but not for "aaaa and 2 more" (15).
  EXPECT_EQ("head: (3 not shown).",
            bounded_list_message("head: ", kNames, ".", 21));
}

TEST(BoundedListMessageTest, HeadAndTailLongerThanMax) {
  // The list still says how many names there are. The caller's buffer cuts the
  // end of the message, as it would have without this helper.
  EXPECT_EQ("head: (3 not shown).",
            bounded_list_message("head: ", kNames, ".", 3));
}

TEST(BoundedListMessageTest, NamesAreNeverCut) {
  const std::vector<std::string> names{"short", std::string(100, 'x'), "z"};
  EXPECT_EQ("short and 2 more", bounded_list_message("", names, "", 50));
}

TEST(BoundedListMessageTest, ManyMaxLengthNamesFitErrorBuffer) {
  const std::string head =
      "Ambiguous VDF 'f' - provided by multiple extensions: ";
  const std::string tail = ". Use qualified name (extension.function).";
  std::vector<std::string> names;
  for (char c = 'a'; c <= 'z'; ++c) names.emplace_back(64, c);

  const std::string message = bounded_list_message(head, names, tail);
  EXPECT_LE(message.size(), kMaxErrorMessageLen);
  EXPECT_TRUE(message.starts_with(head));
  EXPECT_TRUE(message.ends_with(", and 20 more" + tail));
}

TEST(TruncateForMessageTest, ShortValueIsUnchanged) {
  EXPECT_EQ("abc", truncate_for_message("abc", 3));
}

TEST(TruncateForMessageTest, LongValueGetsEllipsis) {
  EXPECT_EQ("abc...", truncate_for_message("abcdef", 3));
}

TEST(TruncateForMessageTest, CutMovesBackToCharacterStart) {
  // "é" is two bytes, C3 A9. A cut after 2 bytes would split it.
  EXPECT_EQ("a...", truncate_for_message("a\xC3\xA9z", 2));
  // A cut after 3 bytes falls between characters.
  EXPECT_EQ("a\xC3\xA9...", truncate_for_message("a\xC3\xA9z", 3));
}

TEST(TruncateForMessageTest, FourByteCharacter) {
  // U+1F600 is F0 9F 98 80.
  const std::string value = "\xF0\x9F\x98\x80\xF0\x9F\x98\x80";
  EXPECT_EQ("\xF0\x9F\x98\x80...", truncate_for_message(value, 6));
}

TEST(TruncateForMessageTest, ZeroBytes) {
  EXPECT_EQ("...", truncate_for_message("abc", 0));
}

}  // namespace villagesql_unittest
