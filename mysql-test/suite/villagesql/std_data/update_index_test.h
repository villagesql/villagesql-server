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

#ifndef UPDATE_INDEX_TEST_H_
#define UPDATE_INDEX_TEST_H_

// The update_index_test series, built by precheck_dropped_index_with_dependents
// in three versions from update_index_test_1_0.cc, _1_1.cc and _1_2.cc, which
// set:
//   UPD_HAS_INDEX       - register the upd_index index type and its profiles;
//   UPD_HAS_ALT_PROFILE - also register the upd_profile_alt profile.
// Every version has UPD_VEC, a fixed 16-byte type, and upd_distance. upd_index
// is a no-op custom index type over UPD_VEC with the profiles upd_profile_l2
// (ASC, the default) and upd_profile_alt (unordered). Its hooks are stubs, as
// in vsql_index_test: no test stores or scans real index data.

#if UPD_HAS_INDEX
#include <villagesql/preview/index_builder.h>
#endif
#include <villagesql/vsql.h>

#include <cstdint>
#include <cstring>
#include <string_view>

static constexpr const char kUpdVec[] = "UPD_VEC";
static constexpr const char kUpdDistance[] = "upd_distance";

static void vec_from_string(std::string_view /*from*/, vsql::CustomResult out) {
  auto buf = out.buffer();
  memset(buf.data(), 0, buf.size());
  out.set_length(buf.size());
}

static void vec_to_string(vsql::CustomArg /*in*/, vsql::StringResult out) {
  out.set(std::string_view("[0,0,0,0]"));
}

static int vec_compare(vsql::CustomArg /*a*/, vsql::CustomArg /*b*/) {
  return 0;
}

constexpr auto UPD_VEC = vsql::make_type<kUpdVec>()
                             .persisted_length(16)
                             .max_decode_buffer_length(256)
                             .from_string<&vec_from_string>()
                             .to_string<&vec_to_string>()
                             .compare<&vec_compare>()
                             .intrinsic_default_str("[0,0,0,0]")
                             .build();

static void upd_distance_impl(vsql::CustomArg /*a*/, vsql::CustomArg /*b*/,
                              vsql::RealResult out) {
  out.set(0.0);
}

static constexpr auto UPD_DISTANCE_FN =
    vsql::make_func<&upd_distance_impl>(kUpdDistance)
        .returns(vsql::REAL)
        .param(UPD_VEC)
        .param(UPD_VEC)
        .deterministic()
        .build();

#if UPD_HAS_INDEX
using namespace vsql::preview_index_builder;

using vsql::preview_storage::MtrCtx;
using vsql::preview_storage::Segment;
using vsql::preview_storage::Space;

struct UpdIndexCtx {};
using Ctx = Index::StorageCtx<UpdIndexCtx>;
struct UpdCursor {};

static bool upd_create(Ctx *, const Index &, Space::Ref, Segment::TrxRef,
                       char *, uint32_t) {
  return false;
}

static bool upd_drop(Ctx *, const Index &, Segment::TrxRef, char *, uint32_t) {
  return false;
}

static bool upd_load(Ctx *, const Index &, Index::StorageRef, char *,
                     uint32_t) {
  return false;
}

static bool upd_insert(Ctx *, const Index &, Segment::TrxRef,
                       IndexScanKey::KeyPartData *, IndexScanKey::KeyPartData *,
                       IndexScanKey::KeyPartRef *, char *, uint32_t) {
  return false;
}

static bool upd_mark_delete(Ctx *, const Index &, Segment::TrxRef,
                            IndexScanKey::KeyPartRef *,
                            IndexScanKey::KeyPartData *,
                            IndexScanKey::KeyPartData *, bool, char *,
                            uint32_t) {
  return false;
}

static bool upd_purge(Ctx *, const Index &, Segment::TrxRef,
                      IndexScanKey::KeyPartRef *, IndexScanKey::KeyPartData *,
                      IndexScanKey::KeyPartData *, char *, uint32_t) {
  return false;
}

static bool upd_begin(Ctx *, const Index &, MtrCtx::Ref, const IndexScanDesc &,
                      Index::Cursor *cursor, bool *eof, char *, uint32_t) {
  *cursor = new UpdCursor{};
  *eof = true;
  return false;
}

static bool upd_position(Index::Cursor, Index::CursorOp, bool *eof, char *,
                         uint32_t) {
  *eof = true;
  return false;
}

static bool upd_fetch(Index::Cursor, IndexScanKey::KeyPartRef *,
                      IndexScanKey::KeyPartRef *, IndexScanKey::KeyPartData *,
                      IndexScanKey::KeyPartData *, Segment::TrxRef *, char *,
                      uint32_t) {
  return false;
}

static bool upd_validate(Index::Cursor, Segment::TrxRef, bool *valid, char *,
                         uint32_t) {
  *valid = true;
  return false;
}

static bool upd_save(Index::Cursor, char *, uint32_t) { return false; }

static bool upd_restore(Index::Cursor, MtrCtx::Ref, bool *eof, char *,
                        uint32_t) {
  *eof = true;
  return false;
}

static void upd_end(Index::Cursor *cursor) {
  delete static_cast<UpdCursor *>(*cursor);
  *cursor = nullptr;
}

static constexpr const char kUpdIndex[] = "upd_index";
static constexpr const char kUpdProfileL2[] = "upd_profile_l2";
static constexpr const char kUpdProfileAlt[] = "upd_profile_alt";
static constexpr const char kUpdHelper[] = "upd_helper";

// clang-format off
static constexpr auto UPD_INDEX =
    make_index_type<kUpdIndex, UpdIndexCtx>()
        .lifecycle()
            .create<&upd_create>()
            .load<&upd_load>()
            .drop<&upd_drop>()

        .dml()
            .insert<&upd_insert>()
            .mark_delete<&upd_mark_delete>()
            .purge<&upd_purge>()

        .scan()
            .begin<&upd_begin>()
            .position<&upd_position>()
            .fetch<&upd_fetch>()
            .validate<&upd_validate>()
            .save<&upd_save>()
            .restore<&upd_restore>()
            .end<&upd_end>()

        .global()
            .capabilities(Index::Support::KNN)
            .storage_props(Index::Storage::HAS_COLUMN_REF | Index::Storage::REF_LOOKUP)

        .build();
// clang-format on

static void upd_helper_impl(vsql::CustomArg /*a*/, vsql::RealResult out) {
  out.set(0.0);
}

static constexpr auto UPD_HELPER_FN =
    make_index_function<&upd_helper_impl>(kUpdHelper)
        .returns(vsql::REAL)
        .param(UPD_VEC)
        .deterministic()
        .build();

static const auto UPD_PROFILE_L2 =
    make_index_profile(kUpdProfileL2)
        .for_type(kUpdVec)
        .using_index(kUpdIndex)
        .with_function<UPD_DISTANCE_FN>(1, FunctionKind::Order)
        .with_helper<UPD_HELPER_FN>(1)
        .ordering(Index::Ordering::ASC)
        .default_for_type(true)
        .build();

#if UPD_HAS_ALT_PROFILE
static const auto UPD_PROFILE_ALT =
    make_index_profile(kUpdProfileAlt)
        .for_type(kUpdVec)
        .using_index(kUpdIndex)
        .with_function<UPD_DISTANCE_FN>(1, FunctionKind::Order)
        .with_helper<UPD_HELPER_FN>(1)
        .ordering(Index::Ordering::NONE)
        .build();
#endif  // UPD_HAS_ALT_PROFILE
#endif  // UPD_HAS_INDEX

#if UPD_HAS_INDEX
static auto INDEX_TYPE = IndexTypeCapability().index_type(UPD_INDEX);
static auto INDEX_PROFILE = IndexProfileCapability()
                                .index_profile(UPD_PROFILE_L2)
#if UPD_HAS_ALT_PROFILE
                                .index_profile(UPD_PROFILE_ALT)
#endif
    ;

VEF_GENERATE_ENTRY_POINTS(vsql::make_extension()
                              .func(UPD_DISTANCE_FN)
                              .with(INDEX_TYPE)
                              .with(INDEX_PROFILE)
                              .type(UPD_VEC))
#else
VEF_GENERATE_ENTRY_POINTS(
    vsql::make_extension().func(UPD_DISTANCE_FN).type(UPD_VEC))
#endif

#endif  // UPDATE_INDEX_TEST_H_
