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

// A STRING result is labelled utf8mb4, but the server does not check the bytes
// a VDF writes into it. bad_text returns 'a' followed by the invalid byte 0xFF.

#include <villagesql/vsql.h>

#include <string_view>

using namespace vsql;

void bad_text_impl(StringResult out) { out.set(std::string_view("a\xFF", 2)); }

VEF_GENERATE_ENTRY_POINTS(make_extension().func(
    make_func<&bad_text_impl>("bad_text").returns(STRING).no_params().build()))
