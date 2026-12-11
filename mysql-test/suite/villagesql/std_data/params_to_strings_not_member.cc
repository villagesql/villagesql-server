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

// Build-error test: .params<P, &Parse, &ToStrings>() given a to_strings
// function that is not P::to_strings.
#include "type_build_common.h"

using namespace vsql;

// Same signature as LenParam::to_strings, but a different function.
void other_to_strings(const tbc::LenParam &p,
                      std::map<std::string, std::string> &out) {
  tbc::LenParam::to_strings(p, out);
}

static constexpr const char kName[] = "TO_STRINGS_NOT_MEMBER";

constexpr auto TO_STRINGS_NOT_MEMBER =
    make_type<kName>()
        .persisted_length(-1)
        .max_decode_buffer_length(16)
        .max_persisted_length(16)
        .params<tbc::LenParam, &tbc::LenParam::parse, &other_to_strings>()
        .resolve_params<&tbc::stub_resolve_params>()
        .from_string<&tbc::stub_param_encode>()
        .to_string<&tbc::stub_param_decode>()
        .compare<&tbc::stub_param_compare>()
        .build();

VEF_GENERATE_ENTRY_POINTS(make_extension().type(TO_STRINGS_NOT_MEMBER))
