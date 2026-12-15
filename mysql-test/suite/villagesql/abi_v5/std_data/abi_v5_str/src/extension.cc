// Copyright (c) 2026 VillageSQL Contributors
//
// This program is free software; you can redistribute it and/or modify
// it under the terms of the GNU General Public License, version 2.0,
// as published by the Free Software Foundation.
//
// This program is designed to work with certain software (including
// but not limited to OpenSSL) that is licensed under separate terms,
// as designated in a particular file or component or in included license
// documentation.  The authors of MySQL hereby grant you an additional
// permission to link the program and your derivative works with the
// separately licensed software that they have either included with
// the program or referenced in the documentation.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License, version 2.0, for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program; if not, write to the Free Software
// Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA

// Built against stable_sdk/v5. bin_to_str returns its BINARY argument's bytes
// as a STRING result, valid utf8mb4 or not.

#include <villagesql/vsql.h>

#include <string_view>

using namespace vsql;

void bin_to_str(BinaryArg in, StringResult out) {
  if (in.is_null()) return out.set_null();
  out.set(std::string_view(reinterpret_cast<const char *>(in.value().data()),
                           in.value().size()));
}

VEF_GENERATE_ENTRY_POINTS(
    make_extension().func(make_func<&bin_to_str>("bin_to_str")
                              .returns(STRING)
                              .param(BINARY)
                              .max_result_length(64)
                              .build()))
