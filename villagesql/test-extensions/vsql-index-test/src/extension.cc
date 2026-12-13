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
//                   produce/return "[0,0,0,0]". Exercises make_type.
//
//   DUMMY_HNSW    - A no-op custom index type that registers all 12 required
//                   lifecycle, DML, and scan hooks as stubs. Every operation
//                   succeeds immediately without doing any real work. Exercises
//                   the full make_index_type builder and validates that
//                   IndexTypeDesc::build() accepts a fully-wired descriptor.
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
//
//   dummy_type_fickle(N), dummy_index_helper, dummy_profile_fickle
//                 - A parameterized type whose resolve_params rejects all
//                   parameters while a marker file exists, and a stub index
//                   that calls its profile helper on insert and at scan begin.
//                   For testing custom indexes on columns whose stored
//                   parameters stop resolving.

#include <villagesql/preview/index_builder.h>
#include <villagesql/vsql.h>

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <string>
#include <string_view>

using namespace vsql::preview_index_builder;

using vsql::preview_storage::MtrCtx;
using vsql::preview_storage::Segment;
using vsql::preview_storage::Space;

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

// ============================================================================
// Vector type codec stubs (fixed 4-element float32, always returns "[0,0,0,0]")
// ============================================================================

template <size_t N>
inline constexpr int64_t DECODE_BUFFER_SIZE = static_cast<int64_t>(N);

static void vector_from_string(std::string_view /*from*/,
                               vsql::CustomResult out) {
  vsql::Span<unsigned char> buf = out.buffer();
  if (buf.size() < 16) {
    out.error("buffer too small");
    return;
  }
  memset(buf.data(), 0, 16);
  out.set_length(16);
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
        .persisted_length(16)
        .max_decode_buffer_length(DECODE_BUFFER_SIZE<256>)

        // Data conversion and compare
        .from_string<&vector_from_string>()
        .to_string<&vector_to_string>()
        .compare<&vector_compare>()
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
// clang-format on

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

// DUMMY_FICKLE_VECTOR(N): a parameterized fixed-length type whose
// resolve_params rejects every parameter set while the marker file
// $MYSQL_TMP_DIR/vsql_test_only_reject_params exists (the same file the
// vsql_test_only FICKLE types use). DUMMY_HELPER_INDEX calls its profile helper
// on insert and at scan begin, as a real vector index does, so a test can see
// what a custom index does once the column's stored parameters stop resolving.
static constexpr const char kDummyFickle[] = "dummy_type_fickle";
static constexpr const char kDummyHelperIndex[] = "dummy_index_helper";
static constexpr const char kDummyFickleProfile[] = "dummy_profile_fickle";
static constexpr const char kDummyFickleDist[] = "dummy_fickle_distance";
static constexpr const char kDummyFickleHelper[] = "dummy_fickle_helper";
static constexpr int64_t kFickleMaxLen = 64;

struct FickleParams {
  int64_t length;

  static FickleParams parse(const std::map<std::string, std::string> &params) {
    auto it = params.find("length");
    return FickleParams{std::strtoll(it->second.c_str(), nullptr, 0)};
  }

  static void to_strings(const FickleParams &p,
                         std::map<std::string, std::string> &out) {
    out["length"] = std::to_string(p.length);
  }
};

static bool fickle_int_to_params(int64_t value,
                                 std::map<std::string, std::string> &params,
                                 char *error_msg) {
  if (value <= 0 || value > kFickleMaxLen) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "dummy_type_fickle length must be between 1 and 64");
    return true;
  }
  params["length"] = std::to_string(value);
  return false;
}

static bool fickle_resolve_params(
    const std::map<std::string, std::string> &params,
    vsql::ResolvedTypeParams *result, char *error_msg) {
  const char *dir = getenv("MYSQL_TMP_DIR");
  const std::string marker = std::string(dir != nullptr ? dir : "/tmp") +
                             "/vsql_test_only_reject_params";
  FILE *f = fopen(marker.c_str(), "r");
  if (f != nullptr) {
    fclose(f);
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "dummy_type_fickle params rejected by marker file");
    return true;
  }
  auto it = params.find("length");
  const int64_t length =
      it == params.end() ? 0 : std::strtoll(it->second.c_str(), nullptr, 0);
  if (length <= 0 || length > kFickleMaxLen) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "dummy_type_fickle length must be between 1 and 64");
    return true;
  }
  result->persisted_length = length;
  result->max_decode_buffer_length = kFickleMaxLen;
  return false;
}

// The value is the input text, zero-padded to N bytes.
static void fickle_from_string(vsql::MaybeParams<FickleParams> &params,
                               std::string_view from, vsql::CustomResult out) {
  if (!params.is_known()) params.set(FickleParams{kFickleMaxLen});
  vsql::Span<unsigned char> buf = out.buffer();
  if (from.size() > buf.size()) {
    out.error("dummy_type_fickle value is too long");
    return;
  }
  memset(buf.data(), 0, buf.size());
  memcpy(buf.data(), from.data(), from.size());
  out.set_length(buf.size());
}

static void fickle_to_string(vsql::CustomArgWith<FickleParams> in,
                             vsql::StringResult out) {
  auto value = in.value();
  size_t len = value.size();
  while (len > 0 && value[len - 1] == 0) len--;
  out.set(std::string_view(reinterpret_cast<const char *>(value.data()), len));
}

static int fickle_compare(vsql::CustomArgWith<FickleParams> a,
                          vsql::CustomArgWith<FickleParams> b) {
  auto va = a.value();
  auto vb = b.value();
  const size_t n = va.size() < vb.size() ? va.size() : vb.size();
  const int c = n == 0 ? 0 : memcmp(va.data(), vb.data(), n);
  if (c != 0) return c;
  return va.size() < vb.size() ? -1 : (va.size() > vb.size() ? 1 : 0);
}

constexpr auto DUMMY_FICKLE_VECTOR =
    vsql::make_type<kDummyFickle>()
        .persisted_length(-1)
        .max_decode_buffer_length(kFickleMaxLen)
        .max_persisted_length(kFickleMaxLen)
        .params<FickleParams, &FickleParams::parse, &FickleParams::to_strings>()
        .int_to_params<&fickle_int_to_params>()
        .resolve_params<&fickle_resolve_params>()
        .from_string<&fickle_from_string>()
        .to_string<&fickle_to_string>()
        .compare<&fickle_compare>()
        .build();

// Helper fn_id 1 of the fickle profile; called by DUMMY_HELPER_INDEX.
static constexpr uint32_t kFickleHelperFnId = 1;

static bool helper_insert(Ctx * /*ctx*/, const Index &index,
                          Segment::TrxRef /*trx_ref*/,
                          IndexScanKey::KeyPartData *key_columns,
                          IndexScanKey::KeyPartData * /*pkey_columns*/,
                          IndexScanKey::KeyPartRef * /*key_ref*/,
                          char * /*err*/, uint32_t /*err_len*/) {
  if (key_columns != nullptr && key_columns[0].data != nullptr) {
    double d = 0;
    index.helper<double>(0, kFickleHelperFnId, &d, key_columns[0]);
  }
  return false;
}

static bool helper_begin(Ctx * /*ctx*/, const Index &index,
                         MtrCtx::Ref /*mctx*/, const IndexScanDesc &scan_desc,
                         Index::Cursor *cursor, bool *eof, char * /*err*/,
                         uint32_t /*err_len*/) {
  if (scan_desc.num_keys() > 0) {
    const IndexScanKey scan_key = scan_desc[0];
    if (scan_key.num_columns() > 0 && scan_key[0].data != nullptr) {
      double d = 0;
      index.helper<double>(0, kFickleHelperFnId, &d, scan_key[0]);
    }
  }
  *cursor = new DummyCursor{};
  *eof = true;
  return false;
}

// clang-format off
static constexpr auto DUMMY_HELPER_INDEX =
    make_index_type<kDummyHelperIndex, DummyHNSWCtx>()
        .lifecycle()
            .create<&dummy_create>()
            .load<&dummy_load>()
            .drop<&dummy_drop>()

        .dml()
            .insert<&helper_insert>()
            .mark_delete<&dummy_mark_delete>()
            .purge<&dummy_purge>()

        .scan()
            .begin<&helper_begin>()
            .position<&dummy_position>()
            .fetch<&dummy_fetch>()
            .validate<&dummy_validate>()
            .save<&dummy_save>()
            .restore<&dummy_restore>()
            .end<&dummy_end>()

        .global()
            .capabilities(Index::Support::KNN)
            .storage_props(Index::Storage::HAS_COLUMN_REF | Index::Storage::REF_LOOKUP)
            .options<DummyHNSWOptions, &dummy_parse_options>()

        .build();
// clang-format on

static void fickle_distance_impl(vsql::CustomArg /*a*/, vsql::CustomArg /*b*/,
                                 vsql::RealResult out) {
  out.set(0.0);
}

static void fickle_helper_impl(vsql::CustomArg /*a*/, vsql::RealResult out) {
  out.set(0.0);
}

static constexpr auto FICKLE_DIST_FN =
    vsql::make_func<&fickle_distance_impl>(kDummyFickleDist)
        .returns(vsql::REAL)
        .param(DUMMY_FICKLE_VECTOR)
        .param(DUMMY_FICKLE_VECTOR)
        .deterministic()
        .build();

static constexpr auto FICKLE_HELPER_FN =
    make_index_function<&fickle_helper_impl>(kDummyFickleHelper)
        .returns(vsql::REAL)
        .param(DUMMY_FICKLE_VECTOR)
        .deterministic()
        .build();

static const auto DUMMY_FICKLE_PROFILE =
    make_index_profile(kDummyFickleProfile)
        .for_type(kDummyFickle)
        .using_index(kDummyHelperIndex)
        .with_function<FICKLE_DIST_FN>(1, FunctionKind::Order)
        .with_helper<FICKLE_HELPER_FN>(kFickleHelperFnId)
        .ordering(Index::Ordering::ASC)
        .default_for_type(true)
        .build();

// ============================================================================
// Extension entry point
// ============================================================================

static auto INDEX_TYPE = vsql::preview_index_builder::IndexTypeCapability()
                             .index_type(DUMMY_HNSW_INDEX)
                             .index_type(DUMMY_HELPER_INDEX);
static auto INDEX_PROFILE =
    vsql::preview_index_builder::IndexProfileCapability()
        .index_profile(DUMMY_HNSW_L2_PROFILE)
        .index_profile(DUMMY_HNSW_DESC_PROFILE)
        .index_profile(DUMMY_HNSW_NONE_PROFILE)
        .index_profile(DUMMY_FICKLE_PROFILE);

VEF_GENERATE_ENTRY_POINTS(vsql::make_extension()
                              .func(DUMMY_L2_FN)
                              .func(FICKLE_DIST_FN)
                              .with(INDEX_TYPE)
                              .with(INDEX_PROFILE)
                              .type(DUMMY_VECTOR)
                              .type(DUMMY_FICKLE_VECTOR))
