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

#include <villagesql/preview/index_builder.h>
#include <villagesql/vsql.h>

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <map>
#include <string>
#include <string_view>

using namespace vsql::preview_index_builder;

using vsql::preview_storage::MtrCtx;
using vsql::preview_storage::Segment;
using vsql::preview_storage::Space;

// Defaults for DUMMY_HNSW's WITH (...) options.
constexpr uint32_t kDefaultM = 16;
constexpr uint32_t kDefaultEfConstruction = 200;

// Largest value each DUMMY_HNSW option may declare.
constexpr unsigned long kMaxM = 65536;
constexpr unsigned long kMaxEfConstruction = kMaxM;

// Options parsed from WITH (...) at CREATE INDEX time.
// Passed as index_ctx->options during create(); available via index_ctx in
// every call. Must stay trivial and standard-layout: the server allocates it
// from the index heap, which runs no constructor and no destructor.
struct DummyHNSWOptions {
  uint32_t M;
  uint32_t ef_construction;

  // Convert a completed parameter set into the struct. Validation is not this
  // function's job: dummy_parse_options has already run and the server
  // refused the index if it reported a problem, so both keys are present and
  // both values are in range. The only failure left is that guarantee being
  // broken, which would mean a bug in dummy_parse_options rather than
  // anything the user wrote.
  static bool parse(const std::map<std::string, std::string> &params,
                    DummyHNSWOptions *out, char *error_msg,
                    uint32_t error_msg_len) {
    if (params.count("m") == 0) {
      snprintf(error_msg, error_msg_len,
               "M is missing from the completed parameters");
      return true;
    }
    if (params.count("ef_construction") == 0) {
      snprintf(error_msg, error_msg_len,
               "ef_construction is missing from the completed parameters");
      return true;
    }

    out->M =
        static_cast<uint32_t>(strtoul(params.at("m").c_str(), nullptr, 10));
    out->ef_construction = static_cast<uint32_t>(
        strtoul(params.at("ef_construction").c_str(), nullptr, 10));
    return false;
  }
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

// Check one unsigned WITH (...) value against its upper bound.
// Returns true and fills error_msg when the value is not acceptable.
static bool dummy_check_option(const char *name, const std::string &val,
                               unsigned long max, char *error_msg,
                               uint32_t error_msg_len) {
  char *end = nullptr;
  unsigned long v = strtoul(val.c_str(), &end, 10);
  if (*end != '\0' || v == 0 || v > max) {
    snprintf(error_msg, error_msg_len,
             "%s must be a positive integer <= %lu, got '%s'", name, max,
             val.c_str());
    return true;
  }
  return false;
}

// Complete and validate DUMMY_HNSW's WITH (...) parameters.
//
// On CREATE INDEX, the server calls this to validate the user-supplied
// parameters and fill in any missing ones with defaults.
// On every index open, the server calls this to validate that the persisted
// parameters are still valid.
static bool dummy_parse_options(std::map<std::string, std::string> &params,
                                char *error_msg, uint32_t error_msg_len) {
  const char *m_opt = "m";
  const char *ef_construction_opt = "ef_construction";

  // Reject anything this index type does not recognize.
  for (const auto &kv : params) {
    const std::string &key = kv.first;
    if (key != m_opt && key != ef_construction_opt && key != "label" &&
        key != "mode") {
      snprintf(error_msg, error_msg_len, "unknown option '%s'", key.c_str());
      return true;
    }
  }

  // Validate what the user supplied, and fill in only what is missing. All
  // validation lives here: what this function leaves in the map is what the
  // server persists, so this is the place a bad value has to be caught.
  if (params.count(m_opt) != 0) {
    if (dummy_check_option("M", params[m_opt], kMaxM, error_msg, error_msg_len))
      return true;
  } else {
    params[m_opt] = std::to_string(kDefaultM);
  }
  if (params.count(ef_construction_opt) != 0) {
    if (dummy_check_option("ef_construction", params[ef_construction_opt],
                           kMaxEfConstruction, error_msg, error_msg_len))
      return true;
  } else {
    params[ef_construction_opt] = std::to_string(kDefaultEfConstruction);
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

// ============================================================================
// Extension entry point
// ============================================================================

static auto INDEX_TYPE =
    vsql::preview_index_builder::IndexTypeCapability().index_type(
        DUMMY_HNSW_INDEX);
static auto INDEX_PROFILE =
    vsql::preview_index_builder::IndexProfileCapability()
        .index_profile(DUMMY_HNSW_L2_PROFILE)
        .index_profile(DUMMY_HNSW_DESC_PROFILE)
        .index_profile(DUMMY_HNSW_NONE_PROFILE);

VEF_GENERATE_ENTRY_POINTS(vsql::make_extension()
                              .func(DUMMY_L2_FN)
                              .with(INDEX_TYPE)
                              .with(INDEX_PROFILE)
                              .type(DUMMY_VECTOR))
