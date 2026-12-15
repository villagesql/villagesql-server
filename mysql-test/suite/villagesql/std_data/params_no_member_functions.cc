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

// Build-error test: .params<P>() with a struct that declares no static parse
// and to_strings. params() must reject it with the static_assert
// "params<P>(): P must declare exactly one static member function P::parse
// and exactly one P::to_strings".

#include "type_build_common.h"

using namespace vsql;

struct BareParams {
  int len;
};

static constexpr const char kName[] = "PARAMS_NO_MEMBER_FUNCTIONS";

constexpr auto PARAMS_NO_MEMBER_FUNCTIONS =
    make_type<kName>()
        .persisted_length(-1)
        .max_decode_buffer_length(16)
        .max_persisted_length(16)
        .params<BareParams>()
        .resolve_params<&tbc::stub_resolve_params>()
        .from_string<&tbc::stub_param_encode>()
        .to_string<&tbc::stub_param_decode>()
        .compare<&tbc::stub_param_compare>()
        .build();

VEF_GENERATE_ENTRY_POINTS(make_extension().type(PARAMS_NO_MEMBER_FUNCTIONS))
