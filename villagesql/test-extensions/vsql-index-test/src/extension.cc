// Copyright (c) 2026 VillageSQL Contributors
//
// This program is free software; you can redistribute it and/or modify
// it under the terms of the GNU General Public License, version 2.0,
// as published by the Free Software Foundation.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License, version 2.0, for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program; if not, write to the Free Software
// Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA

// vsql_index_test extension: exercises the preview custom index builder API
// (vsql::preview_index_builder) through a no-op DUMMY_HNSW index type.
//
// NOTE: This is an internal testing tool, not an example of how to write a
// VillageSQL extension. For guidance on writing extensions, see the examples
// under villagesql/examples/ and the SDK documentation.
//
// This extension defines:
//
//   DUMMY_VECTOR  - A fixed 4-element float32 custom type. Codec stubs always
//                   produce/return "[0,0,0,0]". Exercises make_type. It is
//                   stored in a real external column store (one page per
//                   value), so each row has a distinct column reference, as
//                   the index declares HAS_COLUMN_REF.
//
//   DUMMY_HNSW    - A no-op custom index type that registers all 12 required
//                   lifecycle, DML, and scan hooks as stubs. Every operation
//                   succeeds immediately without doing any real work. Exercises
//                   the full make_index_type builder and validates that
//                   IndexTypeDesc::build() accepts a fully-wired descriptor.
//
//   DUMMY_INLINE  - A 16-byte vector stored inline, without a column store.
//                   DUMMY_HNSW keys on column references, so an index on it
//                   must be rejected. It has its own default profile and
//                   distance function.
//
//   DUMMY_PLAIN   - Like DUMMY_INLINE, stored in the row, but indexable with
//                   DUMMY_ROW. For tests that need a custom index in a table
//                   without a custom column store.
//
//   DUMMY_ROW     - A no-op index type like DUMMY_HNSW, but declaring
//                   HAS_ROW_REF, so it does not need column storage.
//
//   dummy_hnsw_l2 - An index profile binding DUMMY_HNSW to the DUMMY_VECTOR
//                   type with two bindings: dummy_l2_distance (fn_id=1, a
//                   SQL-visible with_function()) and dummy_helper_fn (fn_id=1
//                   in the independent helpers sequence, an internal-only
//                   with_helper()). Exercises IndexProfileBuilder's
//                   with_function<Desc>()/with_helper<Desc>() templates.
//                   Declares ASC ordering and is the default profile.
//
//   dummy_profile_hnsw_desc, dummy_profile_hnsw_none
//                 - Non-default profiles with the same bindings, declaring DESC
//                   and NONE ordering, for tests that need a non-default
//                   profile or another ordering.
//
//   dummy_l2_distance - A stub SQL VDF (DUMMY_VECTOR, DUMMY_VECTOR -> REAL)
//                       registered via make_func, .func(), and
//                       with_function<DUMMY_L2_FN>(). Exercises the
//                       with_function() compile-time checks.
//
//   dummy_helper_fn   - A stub index function (DUMMY_VECTOR -> REAL) registered
//                       via make_index_function and
//                       with_helper<DUMMY_HELPER_FN>().

#include <villagesql/preview/index_builder.h>
#include <villagesql/preview/storage_api.h>
#include <villagesql/preview/storage_builder.h>
#include <villagesql/vsql.h>

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string_view>

using namespace vsql::preview_index_builder;

namespace storage = vsql::preview_storage;
using vsql::preview_storage::MtrCtx;
using vsql::preview_storage::Segment;
using vsql::preview_storage::Space;
using vsql::preview_storage_builder::ColumnStoreCapability;
using vsql::preview_storage_builder::make_column_store;
using vsql::preview_storage_builder::StorageCapability;

// Options parsed from WITH (...) at CREATE INDEX time.
// Passed as index_ctx->options during create(); available via index_ctx in
// every call.
struct DummyHNSWOptions {
  uint32_t M = 16;
  uint32_t ef_construction = 200;
};

// Per-index dummy state. No real data is stored.
struct DummyHNSWCtx {};

using Ctx = Index::StorageCtx<DummyHNSWCtx>;

// A minimal stub cursor. begin() sets *cursor to point at this; end() frees it.
struct DummyCursor {};

// ============================================================================
// Lifecycle stubs
// ============================================================================

static bool dummy_create(Ctx * /*ctx*/, const Index & /*index*/,
                         Space::Ref /*space_ref*/, Segment::TrxRef /*trx_ref*/,
                         char * /*err*/, uint32_t /*err_len*/) {
  return false;
}

static bool dummy_drop(Ctx * /*ctx*/, const Index & /*index*/,
                       Segment::TrxRef /*trx_ref*/, char * /*err*/,
                       uint32_t /*err_len*/) {
  return false;
}

static bool dummy_load(Ctx * /*ctx*/, const Index & /*index*/,
                       Index::StorageRef /*storage_ref*/, char * /*err*/,
                       uint32_t /*err_len*/) {
  return false;
}

// ============================================================================
// DML stubs
// ============================================================================

static bool dummy_insert(Ctx * /*ctx*/, const Index & /*index*/,
                         Segment::TrxRef /*trx_ref*/,
                         IndexScanKey::KeyPartData * /*key_columns*/,
                         IndexScanKey::KeyPartData * /*pkey_columns*/,
                         IndexScanKey::KeyPartRef * /*key_ref*/, char * /*err*/,
                         uint32_t /*err_len*/) {
  return false;
}

static bool dummy_mark_delete(Ctx * /*ctx*/, const Index & /*index*/,
                              Segment::TrxRef /*trx_ref*/,
                              IndexScanKey::KeyPartRef * /*key_ref*/,
                              IndexScanKey::KeyPartData * /*key_columns*/,
                              IndexScanKey::KeyPartData * /*pkey_columns*/,
                              bool /*delete_mark*/, char * /*err*/,
                              uint32_t /*err_len*/) {
  return false;
}

static bool dummy_purge(Ctx * /*ctx*/, const Index & /*index*/,
                        Segment::TrxRef /*trx_ref*/,
                        IndexScanKey::KeyPartRef * /*key_ref*/,
                        IndexScanKey::KeyPartData * /*key_columns*/,
                        IndexScanKey::KeyPartData * /*pkey_columns*/,
                        char * /*err*/, uint32_t /*err_len*/) {
  return false;
}

// ============================================================================
// Scan stubs
// ============================================================================

static bool dummy_begin(Ctx * /*ctx*/, const Index & /*index*/,
                        MtrCtx::Ref /*mctx*/,
                        const IndexScanDesc & /*scan_desc*/,
                        Index::Cursor *cursor, bool *eof, char * /*err*/,
                        uint32_t /*err_len*/) {
  *cursor = new DummyCursor{};
  *eof = true;
  return false;
}

static bool dummy_position(Index::Cursor /*cursor*/, Index::CursorOp /*op*/,
                           bool *eof, char * /*err*/, uint32_t /*err_len*/) {
  *eof = true;
  return false;
}

static bool dummy_fetch(Index::Cursor /*cursor*/,
                        IndexScanKey::KeyPartRef * /*key_ref*/,
                        IndexScanKey::KeyPartRef * /*key_column_refs*/,
                        IndexScanKey::KeyPartData * /*key_columns*/,
                        IndexScanKey::KeyPartData * /*pkey_columns*/,
                        Segment::TrxRef * /*trx_ref*/, char * /*err*/,
                        uint32_t /*err_len*/) {
  return false;
}

static bool dummy_validate(Index::Cursor /*cursor*/,
                           Segment::TrxRef /*trx_ref*/, bool *valid,
                           char * /*err*/, uint32_t /*err_len*/) {
  *valid = true;
  return false;
}

static bool dummy_save(Index::Cursor /*cursor*/, char * /*err*/,
                       uint32_t /*err_len*/) {
  return false;
}

static bool dummy_restore(Index::Cursor /*cursor*/, MtrCtx::Ref /*mctx*/,
                          bool *eof, char * /*err*/, uint32_t /*err_len*/) {
  *eof = true;
  return false;
}

static void dummy_end(Index::Cursor *cursor) {
  delete static_cast<DummyCursor *>(*cursor);
  *cursor = nullptr;
}

// ============================================================================
// Index type registration
// ============================================================================

static constexpr const char kDummyVECTOR[] = "dummy_type_vector";

static constexpr const char kDummyHNSW[] = "dummy_index_hnsw";
static constexpr const char kDummyProfileL2[] = "dummy_profile_hnsw_l2";
static constexpr const char kDummyProfileDesc[] = "dummy_profile_hnsw_desc";
static constexpr const char kDummyProfileNone[] = "dummy_profile_hnsw_none";

static constexpr const char kDummyHNSWFunc1[] = "dummy_l2_distance";
static constexpr const char kDummyHNSWFunc2[] = "dummy_helper_fn";

static constexpr const char kDummyInline[] = "dummy_type_inline";
static constexpr const char kDummyProfileInline[] = "dummy_profile_hnsw_inline";
static constexpr const char kDummyInlineFunc1[] = "dummy_inline_l2_distance";
static constexpr const char kDummyInlineFunc2[] = "dummy_inline_helper_fn";

static constexpr const char kDummyPlain[] = "dummy_type_plain";
static constexpr const char kDummyRow[] = "dummy_index_row";
static constexpr const char kDummyProfileRow[] = "dummy_profile_row";
static constexpr const char kDummyPlainFunc[] = "dummy_plain_l2_distance";

// The persisted DUMMY_VECTOR field is [8-byte Column::Ref placeholder][16-byte
// payload]. The server fills in the reference after the column store insert.
static constexpr uint32_t kVecBytes = 16;
static constexpr size_t kRefSize = 8;  // sizeof(Column::Ref)
static constexpr size_t kFieldSize = kRefSize + kVecBytes;

// ============================================================================
// DUMMY_VECTOR external column store: one data page per stored value. Page
// DATA layout:
//   HEADER_SIZE + 0          [kVecBytes]  payload
//   HEADER_SIZE + kVecBytes  [8]          last-writer trx_ref
//   HEADER_SIZE + ...        [6]          deleting trx_ref (0 if not deleted)
// ============================================================================

constexpr storage::Page::Offset kColOff = storage::Page::HEADER_SIZE;
constexpr storage::Page::Offset kTrxOff = kColOff + kVecBytes;
constexpr storage::Page::Offset kDelTrxOff = kTrxOff + 8;

struct DummyColCtx {
  storage::Space::Ref space = 0;
  storage::Segment::PageRef root_page = storage::Page::INVALID_REF;
};

using ColCtx = storage::Column::StorageCtx<DummyColCtx>;

static storage::Column::StorageRef encode_storage_ref(
    storage::Space::Ref space, storage::Segment::PageRef root) {
  return (static_cast<storage::Column::StorageRef>(space) << 32) |
         static_cast<storage::Column::StorageRef>(root);
}

static bool dummy_col_create(ColCtx *ctx, storage::Space::Ref space,
                             storage::Segment::TrxRef trx, uint32_t /*col_len*/,
                             char *err, uint32_t err_len) {
  storage::Segment::PageRef root_page;
  storage::Segment::RootInfo info;
  if (storage::Segment::create(space, 1, trx, root_page, info) !=
      storage::Error::SUCCESS) {
    snprintf(err, err_len, "dummy column create: %s",
             storage::last_error().data());
    return true;
  }
  ctx->user()->space = space;
  ctx->user()->root_page = root_page;
  ctx->set_ref(encode_storage_ref(space, root_page));
  return false;
}

static bool dummy_col_drop(ColCtx *ctx, storage::Segment::TrxRef trx, char *err,
                           uint32_t err_len) {
  if (storage::Segment::drop(ctx->user()->space, trx, ctx->user()->root_page) !=
      storage::Error::SUCCESS) {
    snprintf(err, err_len, "dummy column drop: %s",
             storage::last_error().data());
    return true;
  }
  return false;
}

static bool dummy_col_load(ColCtx *ctx, storage::Column::StorageRef storage_ref,
                           char * /*err*/, uint32_t /*err_len*/) {
  ctx->user()->space = static_cast<storage::Space::Ref>(storage_ref >> 32);
  ctx->user()->root_page =
      static_cast<storage::Segment::PageRef>(storage_ref & 0xFFFFFFFF);
  ctx->set_ref(storage_ref);
  return false;
}

static bool dummy_col_insert(ColCtx *ctx, storage::MtrCtx::Ref mctx,
                             storage::Segment::TrxRef trx,
                             storage::Column::Data col_data,
                             storage::Column::Ref *col_ref, char *err,
                             uint32_t err_len) {
  if (col_data.length != kVecBytes) {
    snprintf(err, err_len,
             "dummy column insert: expected %u-byte payload, got %u", kVecBytes,
             col_data.length);
    return true;
  }

  storage::Page root;
  if (root.load(ctx->user()->space, ctx->user()->root_page,
                storage::Page::Latch::EXCLUSIVE,
                mctx) != storage::Error::SUCCESS) {
    snprintf(err, err_len, "dummy column insert: root load failed: %s",
             storage::last_error().data());
    return true;
  }
  storage::Segment::Ref seg;
  if (storage::Segment::get_header(root, 0, seg) != storage::Error::SUCCESS) {
    snprintf(err, err_len, "dummy column insert: get segment header failed: %s",
             storage::last_error().data());
    return true;
  }
  storage::Page data_page;
  if (data_page.load_new(seg, mctx) != storage::Error::SUCCESS) {
    snprintf(err, err_len, "dummy column insert: page alloc failed: %s",
             storage::last_error().data());
    return true;
  }

  data_page.write_string(kColOff, col_data.data, col_data.length, mctx);
  data_page.write_integer_8(kTrxOff, static_cast<uint64_t>(trx), mctx);
  data_page.clear_trx_id(kDelTrxOff, mctx);

  *col_ref = static_cast<storage::Column::Ref>(data_page.get_ref());
  return false;
}

static bool dummy_col_select(ColCtx *ctx, storage::MtrCtx::Ref mctx,
                             storage::Column::Ref col_ref,
                             storage::Column::Data *col_data,
                             storage::Segment::TrxRef *trx_ref,
                             storage::Segment::TrxRef *delete_trx_ref,
                             char *err, uint32_t err_len) {
  auto page_num = static_cast<storage::Segment::PageRef>(col_ref);
  storage::Page page;
  if (page.load(ctx->user()->space, page_num, storage::Page::Latch::SHARED,
                mctx) != storage::Error::SUCCESS) {
    snprintf(err, err_len, "dummy column select: page load failed: %s",
             storage::last_error().data());
    return true;
  }
  const unsigned char *base = page.get_data();
  col_data->data = base + kColOff;
  col_data->length = kVecBytes;
  *trx_ref =
      static_cast<storage::Segment::TrxRef>(page.read_integer_8(kTrxOff));
  *delete_trx_ref =
      static_cast<storage::Segment::TrxRef>(page.read_trx_id(kDelTrxOff));
  return false;
}

static bool dummy_col_mark_delete(ColCtx *ctx, storage::MtrCtx::Ref mctx,
                                  storage::Segment::TrxRef trx,
                                  storage::Column::Ref col_ref,
                                  bool delete_mark, char *err,
                                  uint32_t err_len) {
  auto page_num = static_cast<storage::Segment::PageRef>(col_ref);
  storage::Page page;
  if (page.load(ctx->user()->space, page_num, storage::Page::Latch::EXCLUSIVE,
                mctx) != storage::Error::SUCCESS) {
    snprintf(err, err_len, "dummy column mark_delete: page load failed: %s",
             storage::last_error().data());
    return true;
  }
  if (delete_mark) {
    page.write_trx_id(kDelTrxOff, static_cast<uint64_t>(trx), mctx);
  } else {
    page.clear_trx_id(kDelTrxOff, mctx);
  }
  page.write_integer_8(kTrxOff, static_cast<uint64_t>(trx), mctx);
  return false;
}

static bool dummy_col_purge(ColCtx * /*ctx*/, storage::MtrCtx::Ref /*mctx*/,
                            storage::Segment::TrxRef /*trx*/,
                            storage::Column::Ref /*col_ref*/, char * /*err*/,
                            uint32_t /*err_len*/) {
  return false;
}

// ============================================================================
// Vector type codec stubs (fixed 4-element float32, always returns "[0,0,0,0]")
// ============================================================================

template <size_t N>
inline constexpr int64_t DECODE_BUFFER_SIZE = static_cast<int64_t>(N);

static void vector_from_string(std::string_view /*from*/,
                               vsql::CustomResult out) {
  vsql::Span<unsigned char> buf = out.buffer();
  if (buf.size() < kFieldSize) {
    out.error("buffer too small");
    return;
  }
  memset(buf.data(), 0, kFieldSize);
  out.set_length(kFieldSize);
}

static void vector_to_string(vsql::CustomArg /*in*/, vsql::StringResult out) {
  out.set(std::string_view("[0,0,0,0]"));
}

static int vector_compare(vsql::CustomArg /*a*/, vsql::CustomArg /*b*/) {
  return 0;
}

constexpr auto DUMMY_VECTOR =
    vsql::make_type<kDummyVECTOR>()
        // Data length related functions
        .persisted_length(kFieldSize)
        .max_decode_buffer_length(DECODE_BUFFER_SIZE<256>)

        // Data conversion and compare
        .from_string<&vector_from_string>()
        .to_string<&vector_to_string>()
        .compare<&vector_compare>()
        .intrinsic_default_str("[0,0,0,0]")
        .build();

// DUMMY_INLINE is a 16-byte vector stored inline in the row, without a column
// store. DUMMY_HNSW keys on column references, so an index on a DUMMY_INLINE
// column must be rejected.
static void inline_from_string(std::string_view /*from*/,
                               vsql::CustomResult out) {
  vsql::Span<unsigned char> buf = out.buffer();
  if (buf.size() < kVecBytes) {
    out.error("buffer too small");
    return;
  }
  memset(buf.data(), 0, kVecBytes);
  out.set_length(kVecBytes);
}

static void inline_to_string(vsql::CustomArg /*in*/, vsql::StringResult out) {
  out.set(std::string_view("[0,0,0,0]"));
}

static int inline_compare(vsql::CustomArg /*a*/, vsql::CustomArg /*b*/) {
  return 0;
}

constexpr auto DUMMY_INLINE =
    vsql::make_type<kDummyInline>()
        .persisted_length(kVecBytes)
        .max_decode_buffer_length(DECODE_BUFFER_SIZE<256>)
        .from_string<&inline_from_string>()
        .to_string<&inline_to_string>()
        .compare<&inline_compare>()
        .intrinsic_default_str("[0,0,0,0]")
        .build();

constexpr auto DUMMY_PLAIN =
    vsql::make_type<kDummyPlain>()
        .persisted_length(kVecBytes)
        .max_decode_buffer_length(DECODE_BUFFER_SIZE<256>)
        .from_string<&inline_from_string>()
        .to_string<&inline_to_string>()
        .compare<&inline_compare>()
        .intrinsic_default_str("[0,0,0,0]")
        .build();

// Parse WITH (...) options for DUMMY_HNSW. Accepts "M" and "ef_construction".
static bool dummy_parse_options(const vef_index_param_t *params, uint32_t count,
                                DummyHNSWOptions *out, char *error_msg,
                                uint32_t error_msg_len) {
  *out = DummyHNSWOptions{};
  for (uint32_t i = 0; i < count; ++i) {
    const char *key = params[i].key;
    const char *val = params[i].value;
    char *end;
    if (strcmp(key, "m") == 0) {
      unsigned long v = strtoul(val, &end, 10);
      if (*end != '\0' || v == 0 || v > 65536) {
        snprintf(error_msg, error_msg_len,
                 "M must be a positive integer <= 65536, got '%s'", val);
        return true;
      }
      out->M = static_cast<uint32_t>(v);
    } else if (strcmp(key, "ef_construction") == 0) {
      unsigned long v = strtoul(val, &end, 10);
      if (*end != '\0' || v == 0) {
        snprintf(error_msg, error_msg_len,
                 "ef_construction must be a positive integer, got '%s'", val);
        return true;
      }
      out->ef_construction = static_cast<uint32_t>(v);
    } else if (strcmp(key, "label") != 0 && strcmp(key, "mode") != 0) {
      snprintf(error_msg, error_msg_len, "unknown option '%s'", key);
      return true;
    }
  }
  return false;
}

// Build the index type descriptor. This validates at compile time that all 12
// hooks are wired, capabilities is non-zero, and storage_props declares at
// least one reference type.
// clang-format off
static constexpr auto DUMMY_HNSW_INDEX =
    make_index_type<kDummyHNSW, DummyHNSWCtx>()
        .lifecycle()
            .create<&dummy_create>()
            .load<&dummy_load>()
            .drop<&dummy_drop>()

        .dml()
            .insert<&dummy_insert>()
            .mark_delete<&dummy_mark_delete>()
            .purge<&dummy_purge>()

        .scan()
            .begin<&dummy_begin>()
            .position<&dummy_position>()
            .fetch<&dummy_fetch>()
            .validate<&dummy_validate>()
            .save<&dummy_save>()
            .restore<&dummy_restore>()
            .end<&dummy_end>()

        .global()
            .capabilities(Index::Support::KNN)
            .storage_props(Index::Storage::HAS_COLUMN_REF |
                           Index::Storage::REF_LOOKUP)
            .options<DummyHNSWOptions, &dummy_parse_options>()

        .build();
static constexpr auto DUMMY_ROW_INDEX =
    make_index_type<kDummyRow, DummyHNSWCtx>()
        .lifecycle()
            .create<&dummy_create>()
            .load<&dummy_load>()
            .drop<&dummy_drop>()

        .dml()
            .insert<&dummy_insert>()
            .mark_delete<&dummy_mark_delete>()
            .purge<&dummy_purge>()

        .scan()
            .begin<&dummy_begin>()
            .position<&dummy_position>()
            .fetch<&dummy_fetch>()
            .validate<&dummy_validate>()
            .save<&dummy_save>()
            .restore<&dummy_restore>()
            .end<&dummy_end>()

        .global()
            .capabilities(Index::Support::KNN)
            .storage_props(Index::Storage::HAS_ROW_REF)
            .options<DummyHNSWOptions, &dummy_parse_options>()

        .build();
// clang-format on

static constexpr auto kDummyVectorStorage =
    make_column_store<DummyColCtx>(DUMMY_VECTOR)
        .create<&dummy_col_create>()
        .drop<&dummy_col_drop>()
        .load<&dummy_col_load>()
        .insert<&dummy_col_insert>()
        .select<&dummy_col_select>()
        .mark_delete<&dummy_col_mark_delete>()
        .purge<&dummy_col_purge>()
        .build();

// ============================================================================
// Index function (stub)
// ============================================================================
static void dummy_l2_distance_impl(vsql::CustomArg /*a*/, vsql::CustomArg /*b*/,
                                   vsql::RealResult out) {
  out.set(0.0);
}

static void dummy_helper_fn_impl(vsql::CustomArg /*a*/, vsql::RealResult out) {
  out.set(0.0);
}

// DUMMY_L2_FN is a normal SQL VDF: it is registered as a callable SQL
// function via .func() below, and the SAME object is bound into the profile
// via with_function<DUMMY_L2_FN>() so the optimizer can recognize calls to it
// as index-scan-eligible.
static constexpr auto DUMMY_L2_FN =
    vsql::make_func<&dummy_l2_distance_impl>(kDummyHNSWFunc1)
        .returns(vsql::REAL)
        .param(DUMMY_VECTOR)
        .param(DUMMY_VECTOR)
        .deterministic()
        .build();

static constexpr auto DUMMY_HELPER_FN =
    make_index_function<&dummy_helper_fn_impl>(kDummyHNSWFunc2)
        .returns(vsql::REAL)
        .param(DUMMY_VECTOR)
        .deterministic()
        .build();

static void dummy_inline_l2_distance_impl(vsql::CustomArg /*a*/,
                                          vsql::CustomArg /*b*/,
                                          vsql::RealResult out) {
  out.set(0.0);
}

static void dummy_inline_helper_fn_impl(vsql::CustomArg /*a*/,
                                        vsql::RealResult out) {
  out.set(0.0);
}

static constexpr auto DUMMY_INLINE_L2_FN =
    vsql::make_func<&dummy_inline_l2_distance_impl>(kDummyInlineFunc1)
        .returns(vsql::REAL)
        .param(DUMMY_INLINE)
        .param(DUMMY_INLINE)
        .deterministic()
        .build();

static constexpr auto DUMMY_INLINE_HELPER_FN =
    make_index_function<&dummy_inline_helper_fn_impl>(kDummyInlineFunc2)
        .returns(vsql::REAL)
        .param(DUMMY_INLINE)
        .deterministic()
        .build();

static void dummy_plain_l2_distance_impl(vsql::CustomArg /*a*/,
                                         vsql::CustomArg /*b*/,
                                         vsql::RealResult out) {
  out.set(0.0);
}

static constexpr auto DUMMY_PLAIN_L2_FN =
    vsql::make_func<&dummy_plain_l2_distance_impl>(kDummyPlainFunc)
        .returns(vsql::REAL)
        .param(DUMMY_PLAIN)
        .param(DUMMY_PLAIN)
        .deterministic()
        .build();

// ============================================================================
// Index profile
// ============================================================================

static const auto DUMMY_HNSW_L2_PROFILE =
    make_index_profile(kDummyProfileL2)
        .for_type(kDummyVECTOR)
        .using_index(kDummyHNSW)
        .with_function<DUMMY_L2_FN>(1, FunctionKind::Order)
        .with_helper<DUMMY_HELPER_FN>(1)
        .ordering(Index::Ordering::ASC)
        .default_for_type(true)
        .build();

static const auto DUMMY_HNSW_DESC_PROFILE =
    make_index_profile(kDummyProfileDesc)
        .for_type(kDummyVECTOR)
        .using_index(kDummyHNSW)
        .with_function<DUMMY_L2_FN>(1, FunctionKind::Order)
        .with_helper<DUMMY_HELPER_FN>(1)
        .ordering(Index::Ordering::DESC)
        .build();

static const auto DUMMY_HNSW_NONE_PROFILE =
    make_index_profile(kDummyProfileNone)
        .for_type(kDummyVECTOR)
        .using_index(kDummyHNSW)
        .with_function<DUMMY_L2_FN>(1, FunctionKind::Order)
        .with_helper<DUMMY_HELPER_FN>(1)
        .ordering(Index::Ordering::NONE)
        .build();

// Default profile of DUMMY_INLINE, so that CREATE INDEX on an inline column
// reaches the check that DUMMY_HNSW needs column storage.
static const auto DUMMY_HNSW_INLINE_PROFILE =
    make_index_profile(kDummyProfileInline)
        .for_type(kDummyInline)
        .using_index(kDummyHNSW)
        .with_function<DUMMY_INLINE_L2_FN>(1, FunctionKind::Order)
        .with_helper<DUMMY_INLINE_HELPER_FN>(1)
        .ordering(Index::Ordering::ASC)
        .default_for_type(true)
        .build();

static const auto DUMMY_ROW_PROFILE =
    make_index_profile(kDummyProfileRow)
        .for_type(kDummyPlain)
        .using_index(kDummyRow)
        .with_function<DUMMY_PLAIN_L2_FN>(1, FunctionKind::Order)
        .ordering(Index::Ordering::ASC)
        .default_for_type(true)
        .build();

// ============================================================================
// Extension entry point
// ============================================================================

static auto STORAGE = StorageCapability{};
static auto COLUMN_STORE =
    ColumnStoreCapability().column_store(kDummyVectorStorage);
static auto INDEX_TYPE = vsql::preview_index_builder::IndexTypeCapability()
                             .index_type(DUMMY_HNSW_INDEX)
                             .index_type(DUMMY_ROW_INDEX);
static auto INDEX_PROFILE =
    vsql::preview_index_builder::IndexProfileCapability()
        .index_profile(DUMMY_HNSW_L2_PROFILE)
        .index_profile(DUMMY_HNSW_DESC_PROFILE)
        .index_profile(DUMMY_HNSW_NONE_PROFILE)
        .index_profile(DUMMY_HNSW_INLINE_PROFILE)
        .index_profile(DUMMY_ROW_PROFILE);

VEF_GENERATE_ENTRY_POINTS(vsql::make_extension()
                              .with(STORAGE)
                              .with(COLUMN_STORE)
                              .func(DUMMY_L2_FN)
                              .func(DUMMY_INLINE_L2_FN)
                              .func(DUMMY_PLAIN_L2_FN)
                              .with(INDEX_TYPE)
                              .with(INDEX_PROFILE)
                              .type(DUMMY_VECTOR)
                              .type(DUMMY_INLINE)
                              .type(DUMMY_PLAIN))
