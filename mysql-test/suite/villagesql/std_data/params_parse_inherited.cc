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

// Build-error test: a params struct derived from LenParam redeclares
// to_strings but not parse, so P::parse names LenParam::parse, which returns
// LenParam. params() must reject it with the static_assert
// "params<P>(): P::parse must have signature static P
// parse(const std::map<std::string,std::string>&)".

#include "type_build_common.h"

using namespace vsql;

struct DerivedParam : tbc::LenParam {
  static void to_strings(const DerivedParam &p,
                         std::map<std::string, std::string> &out) {
    out["length"] = std::to_string(p.length);
  }
};

void derived_encode(MaybeParams<DerivedParam> &, std::string_view,
                    CustomResult out) {
  out.set_length(0);
}

void derived_decode(CustomArgWith<DerivedParam>, StringResult out) {
  out.set_length(0);
}

int derived_compare(CustomArgWith<DerivedParam>, CustomArgWith<DerivedParam>) {
  return 0;
}

static constexpr const char kName[] = "PARSE_INHERITED";

constexpr auto PARSE_INHERITED =
    make_type<kName>()
        .persisted_length(-1)
        .max_decode_buffer_length(16)
        .max_persisted_length(16)
        .params<DerivedParam>()
        .resolve_params<&tbc::stub_resolve_params>()
        .from_string<&derived_encode>()
        .to_string<&derived_decode>()
        .compare<&derived_compare>()
        .build();

VEF_GENERATE_ENTRY_POINTS(make_extension().type(PARSE_INHERITED))
