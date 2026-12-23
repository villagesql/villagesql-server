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

// An index type for which InnoDB creates no mapping B-tree. It declares
// HAS_ROW_REF alone.

#include "index_build_common.h"
#include "type_build_common.h"

using namespace vsql::preview_index_builder;

static constexpr const char kNoMappingType[] = "NO_MAPPING_TYPE";
static constexpr const char kNoMappingIndex[] = "NO_MAPPING_INDEX";
static constexpr const char kNoMappingProfile[] = "NO_MAPPING_PROFILE";

constexpr auto NO_MAPPING_TYPE = vsql::make_type<kNoMappingType>()
                                     .persisted_length(8)
                                     .max_decode_buffer_length(8)
                                     .from_string<&tbc::stub_encode>()
                                     .to_string<&tbc::stub_decode>()
                                     .compare<&tbc::stub_compare>()
                                     .build();

// clang-format off
static constexpr auto NO_MAPPING_INDEX =
    make_index_type<kNoMappingIndex, ibc::DupCtx>()
        .lifecycle()
            .create<&ibc::dup_create>()
            .load<&ibc::dup_load>()
            .drop<&ibc::dup_drop>()
        .dml()
            .insert<&ibc::dup_insert>()
            .mark_delete<&ibc::dup_mark_delete>()
            .purge<&ibc::dup_purge>()
        .scan()
            .begin<&ibc::dup_begin>()
            .position<&ibc::dup_position>()
            .fetch<&ibc::dup_fetch>()
            .validate<&ibc::dup_validate>()
            .save<&ibc::dup_save>()
            .restore<&ibc::dup_restore>()
            .end<&ibc::dup_end>()
        .global()
            .capabilities(Index::Support::KNN)
            .storage_props(Index::Storage::HAS_ROW_REF)
        .build();
// clang-format on

static const auto NO_MAPPING_PROFILE = make_index_profile(kNoMappingProfile)
                                           .for_type(kNoMappingType)
                                           .using_index(kNoMappingIndex)
                                           .default_for_type(true)
                                           .build();

static auto INDEX_TYPE = IndexTypeCapability().index_type(NO_MAPPING_INDEX);
static auto INDEX_PROFILE =
    IndexProfileCapability().index_profile(NO_MAPPING_PROFILE);

VEF_GENERATE_ENTRY_POINTS(vsql::make_extension()
                              .with(INDEX_TYPE)
                              .with(INDEX_PROFILE)
                              .type(NO_MAPPING_TYPE))
