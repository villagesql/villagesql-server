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

// Bad-registration test: a type sets binary_primary (VEF_PROTOCOL_6) with
// from_binary but without to_binary. The type register
// (build_type_descriptor_v5) must reject it, so INSTALL EXTENSION fails.

#include "type_build_common.h"

using namespace vsql;

static constexpr const char kTypeName[] = "BAD_BINARY_PRIMARY";

constexpr auto BAD_BINARY_PRIMARY = make_type<kTypeName>()
                                        .persisted_length(tbc::kStubSize)
                                        .max_decode_buffer_length(16)
                                        .from_string<&tbc::stub_encode>()
                                        .from_binary<&tbc::stub_from_binary>()
                                        .to_string<&tbc::stub_decode>()
                                        .compare<&tbc::stub_compare>()
                                        .binary_primary()
                                        .build();

VEF_GENERATE_ENTRY_POINTS(make_extension().type(BAD_BINARY_PRIMARY))
