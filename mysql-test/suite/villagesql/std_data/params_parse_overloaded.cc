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

// Build-error test: .params<P>() with a struct whose parse is overloaded.
// &P::parse then names no single function, so params() must reject it with
// the static_assert "params<P>(): P must declare exactly one static member
// function P::parse and exactly one P::to_strings".

#include "type_build_common.h"

using namespace vsql;

struct OverloadedParam : tbc::LenParam {
  static OverloadedParam parse(const std::map<std::string, std::string> &m) {
    return OverloadedParam{tbc::LenParam::parse(m)};
  }
  static OverloadedParam parse(int64_t length) {
    return OverloadedParam{tbc::LenParam{length}};
  }
  static void to_strings(const OverloadedParam &p,
                         std::map<std::string, std::string> &out) {
    out["length"] = std::to_string(p.length);
  }
};

void overloaded_encode(MaybeParams<OverloadedParam> &, std::string_view,
                       CustomResult out) {
  out.set_length(0);
}

void overloaded_decode(CustomArgWith<OverloadedParam>, StringResult out) {
  out.set_length(0);
}

int overloaded_compare(CustomArgWith<OverloadedParam>,
                       CustomArgWith<OverloadedParam>) {
  return 0;
}

static constexpr const char kName[] = "PARSE_OVERLOADED";

constexpr auto PARSE_OVERLOADED =
    make_type<kName>()
        .persisted_length(-1)
        .max_decode_buffer_length(16)
        .max_persisted_length(16)
        .params<OverloadedParam>()
        .resolve_params<&tbc::stub_resolve_params>()
        .from_string<&overloaded_encode>()
        .to_string<&overloaded_decode>()
        .compare<&overloaded_compare>()
        .build();

VEF_GENERATE_ENTRY_POINTS(make_extension().type(PARSE_OVERLOADED))
