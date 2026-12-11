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

// Build-error test: .params<P, &P::parse>() names only one function.
// .params<>() takes P alone, or P with both &P::parse and &P::to_strings, so
// params() must reject it with the static_assert "pass only P".

#include "type_build_common.h"

using namespace vsql;

static constexpr const char kName[] = "PARAMS_ONE_FUNCTION";

constexpr auto PARAMS_ONE_FUNCTION =
    make_type<kName>()
        .persisted_length(-1)
        .max_decode_buffer_length(16)
        .max_persisted_length(16)
        .params<tbc::LenParam, &tbc::LenParam::parse>()
        .resolve_params<&tbc::stub_resolve_params>()
        .from_string<&tbc::stub_param_encode>()
        .to_string<&tbc::stub_param_decode>()
        .compare<&tbc::stub_param_compare>()
        .build();

VEF_GENERATE_ENTRY_POINTS(make_extension().type(PARAMS_ONE_FUNCTION))
