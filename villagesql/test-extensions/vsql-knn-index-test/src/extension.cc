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

// vsql_knn_index_test extension: a FUNCTIONAL KNN custom index that exercises
// the SAME InnoDB-resident surface the real HNSW index (vsql-vector) uses, but
// with a trivially-correct BRUTE-FORCE exact scan as the oracle. It is the
// union of vsql-knn-mem-test (index/KNN/scan/profile) and vsql-storage-test
// (real external column storage), wired the way vsql-vector actually wires it.
//
// Unlike vsql-knn-mem-test -- which stores vectors + primary keys in a flat
// in-memory list and returns the PK at fetch -- this extension:
//
//   * Stores the KVECTOR value in a REAL external column store
//   (make_column_store
//     + StorageCapability + ColumnStoreCapability), so the server hands out a
//     stable col_ref per stored value. The store holds only the vector.
//   * Declares the index with HAS_COLUMN_REF | HAS_ROW_REF. The INDEX owns the
//     row identity: the server hands it the owning row's primary key at insert
//     (pkey_columns, HAS_ROW_REF); the index stores it and returns it at
//     scan_fetch via pkey_columns; the server resolves the base-table row from
//     that primary key (handler::custom_index_pkey_to_row).
//   * The index stores, per row, the col_ref (for the vector) AND the primary
//     key (reference-plus-rowid, like an HNSW node with a resident PK) -- NOT
//     the vector bytes.
//   * At scan time it resolves each stored col_ref back to the vector via
//     get_key_data (the col_ref_to_data_fn path) and computes distance by
//     dispatching through the registered profile HELPER VDF (index.helper<>),
//     exercising the real protocol-3 dispatch -- not a private C++ loop.
//
// So a regression in any of: InnoDB insert routing, profile
// resolution/dispatch, col_ref_to_data_fn, or the index-returned pkey_columns
// row read path, fails this extension's MTR test.
//
// NOTE: internal testing tool, not an example of how to write an extension. The
// scan is exact brute force (no graph); HNSW-graph correctness stays in
// vsql-vector's own tests.
//
// mark_delete only marks an entry, and purge removes the entries of a purged
// delete or of a rolled back insert (see kvec_purge).
//
// A second index type, kvec_l2_ref, declares REF_LOOKUP instead of HAS_ROW_REF.
// It finds entries by the entry reference that insert returns, and the server
// takes the primary key from the mapping B-tree.

#include <villagesql/preview/index_builder.h>
#include <villagesql/preview/storage_api.h>
#include <villagesql/preview/storage_builder.h>
#include <villagesql/vsql.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <vector>

using namespace vsql::preview_index_builder;

namespace storage = vsql::preview_storage;
using vsql::preview_storage::MtrCtx;
using vsql::preview_storage::Segment;
using vsql::preview_storage::Space;
using vsql::preview_storage_builder::ColumnStoreCapability;
using vsql::preview_storage_builder::make_column_store;
using vsql::preview_storage_builder::StorageCapability;

// ============================================================================
// KVECTOR shape and codec
// ============================================================================
//
// Persisted field layout mirrors a real external-column vector (e.g. SVECTOR):
//   [0..7]   Column::Ref placeholder (zero from from_string; the server fills
//            it in with the stable col_ref after the column-store insert).
//   [8..end] kVecDim little-endian float32 elements.
// So the persisted length is 8 + kVecBytes. The prefix only shapes the field
// like a real vector; the index does not read it as the col_ref -- it asks the
// server for the stable ref via get_key_ref at insert (see kvec_insert).

static constexpr uint32_t kVecDim = 4;
static constexpr uint32_t kVecBytes = kVecDim * sizeof(float);
static constexpr size_t kRefSize = 8;  // sizeof(Column::Ref)
static constexpr size_t kFieldSize = kRefSize + kVecBytes;
// The vector is the sole key column, at key position 0.
static constexpr uint32_t kKeyPos = 0;

static float load_float_le(const unsigned char *p) {
  uint32_t bits =
      static_cast<uint32_t>(p[0]) | (static_cast<uint32_t>(p[1]) << 8) |
      (static_cast<uint32_t>(p[2]) << 16) | (static_cast<uint32_t>(p[3]) << 24);
  float f;
  memcpy(&f, &bits, sizeof(f));
  return f;
}

static void store_float_le(unsigned char *p, float f) {
  uint32_t bits;
  memcpy(&bits, &f, sizeof(bits));
  p[0] = static_cast<unsigned char>(bits & 0xff);
  p[1] = static_cast<unsigned char>((bits >> 8) & 0xff);
  p[2] = static_cast<unsigned char>((bits >> 16) & 0xff);
  p[3] = static_cast<unsigned char>((bits >> 24) & 0xff);
}

// Distance over the FLOAT payload (no prefix). Operates on kVecBytes-byte
// float arrays.
static double l2_distance_floats(const unsigned char *a,
                                 const unsigned char *b) {
  double sum = 0.0;
  for (uint32_t i = 0; i < kVecDim; ++i) {
    const double diff =
        static_cast<double>(load_float_le(a + i * sizeof(float))) -
        static_cast<double>(load_float_le(b + i * sizeof(float)));
    sum += diff * diff;
  }
  return std::sqrt(sum);
}

// Cosine distance = 1 - cosine similarity, range [0, 2]. A second, distinct
// metric so the extension binds more than one distance function to different
// index types (see kKVecIndexCos) -- the profile-discrimination test relies on
// this. Operates on kVecBytes-byte float arrays (no prefix).
static double cosine_distance_floats(const unsigned char *a,
                                     const unsigned char *b) {
  double dot = 0.0, na = 0.0, nb = 0.0;
  for (uint32_t i = 0; i < kVecDim; ++i) {
    const double fa = static_cast<double>(load_float_le(a + i * sizeof(float)));
    const double fb = static_cast<double>(load_float_le(b + i * sizeof(float)));
    dot += fa * fb;
    na += fa * fa;
    nb += fb * fb;
  }
  if (na == 0.0 || nb == 0.0) return 1.0;
  return 1.0 - dot / (std::sqrt(na) * std::sqrt(nb));
}

// ============================================================================
// KVECTOR external column store (models vsql-storage-test's STORED_INT store).
// One data page per stored value. Page DATA layout:
//   HEADER_SIZE + 0          [kVecBytes]  float payload (col_data)
//   HEADER_SIZE + kVecBytes  [8]          last-writer trx_ref (6 bytes used)
//   HEADER_SIZE + ...        [6]          deleting trx_ref (0 if not deleted)
//   HEADER_SIZE + ...        [1]          1 if the page is on the free list
//   HEADER_SIZE + ...        [4]          next page on the free list (0 = last)
// The store holds only the vector; the index owns the row identity, so no rowid
// is persisted here.
//
// Purge puts a value's page on a free list, and insert takes the first page of
// the list before it allocates a new one. The root page holds the first free
// page (0 = empty list) after the segment header. Page 0 is the tablespace
// header, never a data page.
// ============================================================================

constexpr storage::Page::Offset kColOff = storage::Page::HEADER_SIZE;
constexpr storage::Page::Offset kTrxOff = kColOff + kVecBytes;
constexpr storage::Page::Offset kDelTrxOff = kTrxOff + 8;
constexpr storage::Page::Offset kFreeOff = kDelTrxOff + 8;
constexpr storage::Page::Offset kNextFreeOff = kFreeOff + 1;

// Offset of the first free page within the DATA area of the root page.
constexpr storage::Page::Offset kFreeHeadOff =
    storage::Page::HEADER_SIZE + storage::Segment::NUM_SEGMENTS_SIZE +
    storage::Segment::HEADER_SIZE + storage::Segment::MARKER_SIZE;

struct KVecColCtx {
  storage::Space::Ref space = 0;
  storage::Segment::PageRef root_page = storage::Page::INVALID_REF;
};

using ColCtx = storage::Column::StorageCtx<KVecColCtx>;

static storage::Column::StorageRef encode_storage_ref(
    storage::Space::Ref space, storage::Segment::PageRef root) {
  return (static_cast<storage::Column::StorageRef>(space) << 32) |
         static_cast<storage::Column::StorageRef>(root);
}

static bool kvec_col_create(ColCtx *ctx, storage::Space::Ref space,
                            storage::Segment::TrxRef trx, uint32_t /*col_len*/,
                            char *err, uint32_t err_len) {
  storage::Segment::PageRef root_page;
  if (storage::Segment::create(space, 1, trx, root_page) !=
      storage::Error::SUCCESS) {
    snprintf(err, err_len, "kvector create: %s", storage::last_error().data());
    return true;
  }
  ctx->user()->space = space;
  ctx->user()->root_page = root_page;
  ctx->set_ref(encode_storage_ref(space, root_page));
  return false;
}

static bool kvec_col_drop(ColCtx *ctx, storage::Segment::TrxRef trx, char *err,
                          uint32_t err_len) {
  if (storage::Segment::drop(ctx->user()->space, trx, ctx->user()->root_page) !=
      storage::Error::SUCCESS) {
    snprintf(err, err_len, "kvector drop: %s", storage::last_error().data());
    return true;
  }
  return false;
}

static bool kvec_col_load(ColCtx *ctx, storage::Column::StorageRef storage_ref,
                          char * /*err*/, uint32_t /*err_len*/) {
  ctx->user()->space = static_cast<storage::Space::Ref>(storage_ref >> 32);
  ctx->user()->root_page =
      static_cast<storage::Segment::PageRef>(storage_ref & 0xFFFFFFFF);
  ctx->set_ref(storage_ref);
  return false;
}

static bool kvec_col_insert(ColCtx *ctx, storage::MtrCtx::Ref mctx,
                            storage::Segment::TrxRef trx,
                            storage::Column::Data col_data,
                            storage::Column::Ref *col_ref, char *err,
                            uint32_t err_len) {
  if (col_data.length != kVecBytes) {
    snprintf(err, err_len, "kvector insert: expected %u-byte payload, got %u",
             kVecBytes, col_data.length);
    return true;
  }

  storage::Page root;
  if (root.load(ctx->user()->space, ctx->user()->root_page,
                storage::Page::Latch::EXCLUSIVE,
                mctx) != storage::Error::SUCCESS) {
    snprintf(err, err_len, "kvector insert: root load failed: %s",
             storage::last_error().data());
    return true;
  }
  storage::Segment::Ref seg = storage::Segment::get_header(root, 0);
  if (seg == nullptr) {
    snprintf(err, err_len, "kvector insert: segment header not found");
    return true;
  }
  storage::Page data_page;
  const storage::Segment::PageRef free_page = root.read_integer_4(kFreeHeadOff);
  if (free_page != 0) {
    if (data_page.load(ctx->user()->space, free_page,
                       storage::Page::Latch::EXCLUSIVE,
                       mctx) != storage::Error::SUCCESS) {
      snprintf(err, err_len, "kvector insert: free page load failed: %s",
               storage::last_error().data());
      return true;
    }
    if (data_page.read_integer_1(kFreeOff) != 1) {
      snprintf(err, err_len,
               "kvector insert: page %u on the free list is not free",
               free_page);
      return true;
    }
    root.write_integer_4(kFreeHeadOff, data_page.read_integer_4(kNextFreeOff),
                         mctx);
    data_page.write_integer_1(kFreeOff, 0, mctx);
    data_page.write_integer_4(kNextFreeOff, 0, mctx);
  } else if (data_page.load_new(seg, mctx) != storage::Error::SUCCESS) {
    snprintf(err, err_len, "kvector insert: page alloc failed: %s",
             storage::last_error().data());
    return true;
  }

  data_page.write_string(kColOff, col_data.data, col_data.length, mctx);
  data_page.write_trx_id(kTrxOff, static_cast<uint64_t>(trx), mctx);
  data_page.clear_trx_id(kDelTrxOff, mctx);

  *col_ref = static_cast<storage::Column::Ref>(data_page.get_ref());
  return false;
}

static bool kvec_col_select(ColCtx *ctx, storage::MtrCtx::Ref mctx,
                            storage::Column::Ref col_ref,
                            storage::Column::Data *col_data,
                            storage::Segment::TrxRef *trx_ref,
                            storage::Segment::TrxRef *delete_trx_ref, char *err,
                            uint32_t err_len) {
  auto page_num = static_cast<storage::Segment::PageRef>(col_ref);
  storage::Page page;
  if (page.load(ctx->user()->space, page_num, storage::Page::Latch::SHARED,
                mctx) != storage::Error::SUCCESS) {
    snprintf(err, err_len, "kvector select: page load failed: %s",
             storage::last_error().data());
    return true;
  }
  if (page.read_integer_1(kFreeOff) != 0) {
    snprintf(err, err_len, "kvector select: page %u is free", page_num);
    return true;
  }
  const unsigned char *base = page.get_data();
  col_data->data = base + kColOff;
  col_data->length = kVecBytes;
  *trx_ref =
      static_cast<storage::Segment::TrxRef>(page.read_trx_id(kTrxOff));
  *delete_trx_ref =
      static_cast<storage::Segment::TrxRef>(page.read_trx_id(kDelTrxOff));
  return false;
}

static bool kvec_col_mark_delete(ColCtx *ctx, storage::MtrCtx::Ref mctx,
                                 storage::Segment::TrxRef trx,
                                 storage::Column::Ref col_ref, bool delete_mark,
                                 char *err, uint32_t err_len) {
  auto page_num = static_cast<storage::Segment::PageRef>(col_ref);
  storage::Page page;
  if (page.load(ctx->user()->space, page_num, storage::Page::Latch::EXCLUSIVE,
                mctx) != storage::Error::SUCCESS) {
    snprintf(err, err_len, "kvector mark_delete: page load failed: %s",
             storage::last_error().data());
    return true;
  }
  if (page.read_integer_1(kFreeOff) != 0) {
    snprintf(err, err_len, "kvector mark_delete: page %u is free", page_num);
    return true;
  }
  if (delete_mark) {
    page.write_trx_id(kDelTrxOff, static_cast<uint64_t>(trx), mctx);
  } else {
    page.clear_trx_id(kDelTrxOff, mctx);
  }
  page.write_trx_id(kTrxOff, static_cast<uint64_t>(trx), mctx);
  return false;
}

static bool kvec_col_purge(ColCtx *ctx, storage::MtrCtx::Ref mctx,
                           storage::Segment::TrxRef trx,
                           storage::Column::Ref col_ref, char *err,
                           uint32_t err_len) {
  auto page_num = static_cast<storage::Segment::PageRef>(col_ref);

  // Root before data page, as in insert.
  storage::Page root;
  if (root.load(ctx->user()->space, ctx->user()->root_page,
                storage::Page::Latch::EXCLUSIVE,
                mctx) != storage::Error::SUCCESS) {
    snprintf(err, err_len, "kvector purge: root load failed: %s",
             storage::last_error().data());
    return true;
  }
  storage::Page page;
  if (page.load(ctx->user()->space, page_num, storage::Page::Latch::EXCLUSIVE,
                mctx) != storage::Error::SUCCESS) {
    snprintf(err, err_len, "kvector purge: page load failed: %s",
             storage::last_error().data());
    return true;
  }

  // A purge repeated after a restart finds the page free.
  if (page.read_integer_1(kFreeOff) != 0) return false;

  // A delete-marked value is purged by its deleting transaction, an unmarked
  // one (a rolled back insert) by its inserting transaction. A page another
  // transaction has written since is not this purge's.
  const uint64_t owner = page.is_trx_id_empty(kDelTrxOff)
                             ? page.read_trx_id(kTrxOff)
                             : page.read_trx_id(kDelTrxOff);
  if (owner != static_cast<uint64_t>(trx)) return false;

  page.clear_trx_id(kTrxOff, mctx);
  page.clear_trx_id(kDelTrxOff, mctx);
  page.write_integer_1(kFreeOff, 1, mctx);
  page.write_integer_4(kNextFreeOff, root.read_integer_4(kFreeHeadOff), mctx);
  root.write_integer_4(kFreeHeadOff, page_num, mctx);
  return false;
}

// ============================================================================
// KVECTOR type codec: text "[f0,f1,f2,f3]" <-> [8-byte ref placeholder][floats]
// ============================================================================

template <size_t N>
inline constexpr int64_t DECODE_BUFFER_SIZE = static_cast<int64_t>(N);

static void kvector_from_string(std::string_view from, vsql::CustomResult out) {
  vsql::Span<unsigned char> buf = out.buffer();
  if (buf.size() < kFieldSize) {
    out.error("kvector: decode buffer too small");
    return;
  }
  // [0..7] zero Column::Ref placeholder (server fills after column insert).
  memset(buf.data(), 0, kRefSize);
  unsigned char *floats = buf.data() + kRefSize;

  const char *p = from.data();
  const char *end = p + from.size();
  auto skip_ws = [&]() {
    while (p < end &&
           (*p == ' ' || *p == '\t' || *p == '[' || *p == ']' || *p == ','))
      ++p;
  };
  uint32_t count = 0;
  while (count < kVecDim) {
    skip_ws();
    if (p >= end) break;
    char *num_end = nullptr;
    const double val = strtod(p, &num_end);
    if (num_end == p) {
      out.error("kvector: expected a number");
      return;
    }
    store_float_le(floats + count * sizeof(float), static_cast<float>(val));
    p = num_end;
    ++count;
  }
  // A wrong element count is a bad value, as vsql-vector's SVECTOR reports a
  // wrong dimension: the server raises it, while a non-number above raises
  // the extension's own error. Tests use both paths.
  if (count != kVecDim) {
    out.warning("kvector: expected exactly 4 elements");
    return;
  }
  out.set_length(kFieldSize);
}

static void kvector_to_string(vsql::CustomArg in, vsql::StringResult out) {
  auto data = in.value();
  if (data.size() < kFieldSize) return;
  const unsigned char *floats = data.data() + kRefSize;
  char text[128];
  int pos = 0;
  pos += snprintf(text + pos, sizeof(text) - pos, "[");
  for (uint32_t i = 0; i < kVecDim; ++i) {
    const float f = load_float_le(floats + i * sizeof(float));
    pos += snprintf(text + pos, sizeof(text) - pos, "%s%g", i == 0 ? "" : ",",
                    static_cast<double>(f));
  }
  pos += snprintf(text + pos, sizeof(text) - pos, "]");
  out.set(std::string_view(text, static_cast<size_t>(pos)));
}

// Binary form: the kVecDim little-endian float32 elements, without the
// Column::Ref placeholder that only the stored field carries. from_binary
// writes a zero placeholder, as kvector_from_string does.
static void kvector_from_binary(vsql::Span<const unsigned char> from,
                                vsql::CustomResult out) {
  if (from.size() != kVecBytes) {
    out.error("kvector: binary form must be " + std::to_string(kVecBytes) +
              " bytes");
    return;
  }
  vsql::Span<unsigned char> buf = out.buffer();
  if (buf.size() < kFieldSize) {
    out.error("kvector: decode buffer too small");
    return;
  }
  memset(buf.data(), 0, kRefSize);
  memcpy(buf.data() + kRefSize, from.data(), kVecBytes);
  out.set_length(kFieldSize);
}

static void kvector_to_binary(vsql::CustomArg in, vsql::BinaryResult out) {
  auto data = in.value();
  if (data.size() < kFieldSize) return;
  out.set({data.data() + kRefSize, kVecBytes});
}

static int kvector_compare(vsql::CustomArg a, vsql::CustomArg b) {
  // Compare the float payload (skip the ref prefix), like SVECTOR.
  auto va = a.value();
  auto vb = b.value();
  if (va.size() < kFieldSize || vb.size() < kFieldSize) return 0;
  return memcmp(va.data() + kRefSize, vb.data() + kRefSize, kVecBytes);
}

// ============================================================================
// Index: stores ONE col_ref per row (reference-only), brute-force KNN scan.
// ============================================================================

// A primary key as its field parts, in clustered-index key order.
using PrimaryKey = std::vector<std::vector<unsigned char>>;

// Per-index state: one entry per row, each holding the stored col_ref (for the
// vector, resolved via get_key_data during the scan) AND the owning row's
// primary key (all parts). The index owns the row identity: the server hands it
// the primary key at insert (pkey_columns, HAS_ROW_REF), the index stores it
// here and returns it at scan_fetch via pkey_columns, and the server resolves
// the row from it. A real index would page-back this store; a brute-force test
// index keeps it arena-resident.
struct KVecEntry {
  IndexScanKey::KeyPartRef ref;  // vector's column reference
  PrimaryKey pkey;               // owning row's primary key (all parts)
  // Entry reference returned by insert and passed back by mark_delete and
  // purge. Set only by the REF_LOOKUP index type; 0 otherwise.
  uint64_t key_ref = 0;
  // Transaction that inserted the entry, returned by scan_fetch.
  Segment::TrxRef trx;
  // Transaction that deleted the row or updated its key, set by mark_delete;
  // 0 if the entry is not delete-marked. A consistent read compares it with its
  // read view, and scan_validate rejects a marked entry. Shared with the scan
  // cursors so a locking read sees a mark made after the scan began.
  std::shared_ptr<std::atomic<uint64_t>> delete_trx =
      std::make_shared<std::atomic<uint64_t>>(0);
};
struct KVecStore {
  std::vector<KVecEntry> entries;
  // Guards entries. Like vsql-vector's operation mutex: writers (insert) take
  // it exclusive, readers (scan) take it shared, so a concurrent DDL build can
  // insert from multiple threads and a scan sees a consistent list.
  std::shared_mutex mutex;
};
// The entries outlive the index context: InnoDB unloads and loads an index
// again when it reloads the table (instant DDL, eviction from the dictionary
// cache), and a real index keeps its entries on pages across that. Each
// store is registered under the storage ref create gives the index, and load
// finds it again. A server restart still loses the entries.
struct KVecIndexCtx {
  std::shared_ptr<KVecStore> store = std::make_shared<KVecStore>();
};
static std::mutex g_store_registry_mutex;
static std::map<Index::StorageRef, std::shared_ptr<KVecStore>>
    g_store_registry;
// Seeded from the clock so that refs handed out after a restart do not repeat
// refs stored in the dictionary before it.
static std::atomic<Index::StorageRef> g_next_storage_ref{static_cast<
    Index::StorageRef>(
    std::chrono::system_clock::now().time_since_epoch().count())};

using IdxCtx = Index::StorageCtx<KVecIndexCtx>;

// Observability: prove the custom scan/insert actually executed. Atomic because
// concurrent queries scan the same index and concurrent inserts (DML or a
// concurrent DDL build) fire from many threads.
static std::atomic<long long> g_scan_begin_count{0};
static std::atomic<long long> g_scan_fetch_count{0};
static std::atomic<long long> g_insert_count{0};
// Scans that ranked entries with the index's own distance code, picked by
// the bound profile's name, instead of calling the profile's helper.
static std::atomic<long long> g_native_scan_count{0};
// Number of entries currently held by all indexes, delete-marked ones included.
// Not reset: insert, purge and drop keep it exact.
static std::atomic<long long> g_entry_count{0};
// Number of scan cursors that were created and not yet ended. Unlike the
// counters above, it is not reset: it shows a cursor the server never ended.
static std::atomic<long long> g_open_cursor_count{0};
// Number of delete marks of an entry that the same transaction had already
// delete-marked. The server must mark an entry once; not reset.
static std::atomic<long long> g_repeat_mark_count{0};
// Source of the entry references handed out by the REF_LOOKUP index type.
static std::atomic<uint64_t> g_next_key_ref{1};

struct KVecCursor {
  struct Result {
    IndexScanKey::KeyPartRef ref;  // vector column reference
    PrimaryKey pkey;  // owning row's primary key (copied, all parts)
    uint64_t key_ref;     // entry reference of a REF_LOOKUP index, else 0
    Segment::TrxRef trx;  // transaction that inserted the entry
    std::shared_ptr<std::atomic<uint64_t>> delete_trx;  // entry's delete mark
  };
  std::vector<Result> results;
  size_t pos = 0;
};

static bool kvec_create(IdxCtx *ctx, const Index & /*index*/,
                        Space::Ref /*space_ref*/, Segment::TrxRef /*trx_ref*/,
                        char * /*err*/, uint32_t /*err_len*/) {
  const Index::StorageRef ref = g_next_storage_ref++;
  ctx->set_ref(ref);
  std::lock_guard<std::mutex> lock(g_store_registry_mutex);
  g_store_registry[ref] = ctx->user()->store;
  return false;
}

static bool kvec_drop(IdxCtx *ctx, const Index & /*index*/,
                      Segment::TrxRef /*trx_ref*/, char * /*err*/,
                      uint32_t /*err_len*/) {
  {
    std::lock_guard<std::mutex> registry_lock(g_store_registry_mutex);
    g_store_registry.erase(ctx->get_ref());
  }
  // Exclusive, like insert: entries is only ever touched under the mutex.
  std::unique_lock<std::shared_mutex> lock(ctx->user()->store->mutex);
  g_entry_count -= static_cast<long long>(ctx->user()->store->entries.size());
  ctx->user()->store->entries.clear();
  return false;
}

static bool kvec_load(IdxCtx *ctx, const Index & /*index*/,
                      Index::StorageRef storage_ref, char * /*err*/,
                      uint32_t /*err_len*/) {
  ctx->set_ref(storage_ref);
  std::lock_guard<std::mutex> lock(g_store_registry_mutex);
  auto [it, added] = g_store_registry.try_emplace(storage_ref, ctx->user()->store);
  if (!added) ctx->user()->store = it->second;
  return false;
}

static bool kvec_insert(IdxCtx *ctx, const Index &index,
                        Segment::TrxRef trx_ref,
                        IndexScanKey::KeyPartData *key_columns,
                        IndexScanKey::KeyPartData *pkey_columns,
                        IndexScanKey::KeyPartRef * /*key_ref*/, char *err,
                        uint32_t err_len) {
  if (key_columns == nullptr || key_columns[0].data == nullptr) {
    snprintf(err, err_len, "kvec_l2: missing key column");
    return true;
  }
  // HAS_ROW_REF: the server hands the owning row's primary key (all parts) in
  // pkey_columns. The index owns it -- store it now, return it at scan_fetch.
  const uint32_t num_pk_parts = index.get_primary_num_key_cols();
  if (pkey_columns == nullptr || num_pk_parts == 0) {
    snprintf(err, err_len, "kvec_l2: missing primary key at insert");
    return true;
  }
  // Ask the server for the stable col_ref of this stored value (get_key_ref /
  // col_data_to_ref_fn) -- the ref is NOT assumed to be embedded in the key
  // bytes. This mirrors vsql-vector's create_node (get_key_ref), which the ABI
  // requires: the server computes the col_ref for a value in the column store.
  IndexScanKey::KeyPartRef ref;
  if (index.get_key_ref(kKeyPos, key_columns[0], &ref)) {
    snprintf(err, err_len, "kvec_l2: get_key_ref failed: %s",
             index.get_error());
    return true;
  }
  KVecEntry entry;
  entry.ref = ref;
  entry.trx = trx_ref;
  // Primary-key parts are NOT NULL, but a part may be zero-length (an empty
  // VARCHAR/VARBINARY) -- a valid key value.
  entry.pkey.reserve(num_pk_parts);
  for (uint32_t i = 0; i < num_pk_parts; i++) {
    entry.pkey.emplace_back(pkey_columns[i].data,
                            pkey_columns[i].data + pkey_columns[i].length);
  }
  // Exclusive lock: a concurrent DDL build inserts each scanned row from
  // multiple worker threads (like vsql-vector's unique_lock on its operation
  // mutex).
  std::unique_lock<std::shared_mutex> lock(ctx->user()->store->mutex);
  ctx->user()->store->entries.push_back(std::move(entry));
  ++g_insert_count;
  ++g_entry_count;
  return false;
}

static bool kvec_mark_delete(IdxCtx *ctx, const Index &index,
                             Segment::TrxRef trx_ref,
                             IndexScanKey::KeyPartRef * /*key_ref*/,
                             IndexScanKey::KeyPartData *key_columns,
                             IndexScanKey::KeyPartData *pkey_columns,
                             bool delete_mark, char *err, uint32_t err_len) {
  if (key_columns == nullptr || key_columns[0].data == nullptr ||
      pkey_columns == nullptr) {
    snprintf(err, err_len, "kvec_l2: missing key at mark_delete");
    return true;
  }
  // This index has no REF_LOOKUP capability, so key_ref is not provided.
  // Identify the entry the way insert created it: by the column reference of
  // the key value and the primary key of the row.
  IndexScanKey::KeyPartRef ref;
  if (index.get_key_ref(kKeyPos, key_columns[0], &ref)) {
    snprintf(err, err_len, "kvec_l2: get_key_ref failed: %s",
             index.get_error());
    return true;
  }
  const uint32_t num_pk_parts = index.get_primary_num_key_cols();
  std::shared_lock<std::shared_mutex> lock(ctx->user()->store->mutex);
  for (const KVecEntry &entry : ctx->user()->store->entries) {
    if (entry.ref != ref || entry.pkey.size() != num_pk_parts) continue;
    bool same_pk = true;
    for (uint32_t i = 0; i < num_pk_parts && same_pk; i++) {
      same_pk = entry.pkey[i].size() == pkey_columns[i].length &&
                (entry.pkey[i].empty() ||
                 memcmp(entry.pkey[i].data(), pkey_columns[i].data,
                        pkey_columns[i].length) == 0);
    }
    if (same_pk) {
      if (delete_mark &&
          entry.delete_trx->load() == static_cast<uint64_t>(trx_ref)) {
        ++g_repeat_mark_count;
      }
      entry.delete_trx->store(delete_mark ? static_cast<uint64_t>(trx_ref) : 0);
    }
  }
  return false;
}

// Removes the entry of the key value and row that purge or rollback names:
//  * purge of a delete-marked entry names the deleting transaction;
//  * rollback of an insert names the inserting transaction, and the entry is
//    not delete-marked, as undo of a delete unmarks it first.
// Removing nothing is not an error: the entry may already be gone.
static bool kvec_purge(IdxCtx *ctx, const Index &index, Segment::TrxRef trx_ref,
                       IndexScanKey::KeyPartRef * /*key_ref*/,
                       IndexScanKey::KeyPartData *key_columns,
                       IndexScanKey::KeyPartData *pkey_columns, char *err,
                       uint32_t err_len) {
  if (key_columns == nullptr || key_columns[0].data == nullptr ||
      pkey_columns == nullptr) {
    snprintf(err, err_len, "kvec_l2: missing key at purge");
    return true;
  }
  IndexScanKey::KeyPartRef ref;
  if (index.get_key_ref(kKeyPos, key_columns[0], &ref)) {
    snprintf(err, err_len, "kvec_l2: get_key_ref failed: %s",
             index.get_error());
    return true;
  }
  const uint32_t num_pk_parts = index.get_primary_num_key_cols();
  const auto trx = static_cast<uint64_t>(trx_ref);
  std::unique_lock<std::shared_mutex> lock(ctx->user()->store->mutex);
  auto &entries = ctx->user()->store->entries;
  const auto matches = [&](const KVecEntry &entry) {
    if (entry.ref != ref || entry.pkey.size() != num_pk_parts) return false;
    for (uint32_t i = 0; i < num_pk_parts; i++) {
      if (entry.pkey[i].size() != pkey_columns[i].length ||
          (!entry.pkey[i].empty() &&
           memcmp(entry.pkey[i].data(), pkey_columns[i].data,
                  pkey_columns[i].length) != 0)) {
        return false;
      }
    }
    const uint64_t del = entry.delete_trx->load();
    return del == trx || (del == 0 && static_cast<uint64_t>(entry.trx) == trx);
  };
  const auto last = std::remove_if(entries.begin(), entries.end(), matches);
  g_entry_count -= static_cast<long long>(entries.end() - last);
  entries.erase(last, entries.end());
  return false;
}

// The REF_LOOKUP index type. Unlike the index type above it does not store the
// primary key (the server maps the column reference to it through the mapping
// B-tree), and it finds an entry only by the entry reference that insert
// returned and the server passes back.
static bool kvec_ref_insert(IdxCtx *ctx, const Index &index,
                            Segment::TrxRef trx_ref,
                            IndexScanKey::KeyPartData *key_columns,
                            IndexScanKey::KeyPartData * /*pkey_columns*/,
                            IndexScanKey::KeyPartRef *key_ref, char *err,
                            uint32_t err_len) {
  if (key_columns == nullptr || key_columns[0].data == nullptr ||
      key_ref == nullptr) {
    snprintf(err, err_len, "kvec_l2_ref: missing key column");
    return true;
  }
  IndexScanKey::KeyPartRef ref;
  if (index.get_key_ref(kKeyPos, key_columns[0], &ref)) {
    snprintf(err, err_len, "kvec_l2_ref: get_key_ref failed: %s",
             index.get_error());
    return true;
  }
  KVecEntry entry;
  entry.ref = ref;
  entry.trx = trx_ref;
  entry.key_ref = g_next_key_ref++;
  *key_ref = entry.key_ref;
  std::unique_lock<std::shared_mutex> lock(ctx->user()->store->mutex);
  ctx->user()->store->entries.push_back(std::move(entry));
  ++g_insert_count;
  ++g_entry_count;
  return false;
}

static bool kvec_ref_mark_delete(IdxCtx *ctx, const Index & /*index*/,
                                 Segment::TrxRef trx_ref,
                                 IndexScanKey::KeyPartRef *key_ref,
                                 IndexScanKey::KeyPartData * /*key_columns*/,
                                 IndexScanKey::KeyPartData * /*pkey_columns*/,
                                 bool delete_mark, char *err,
                                 uint32_t err_len) {
  if (key_ref == nullptr || *key_ref == 0) {
    snprintf(err, err_len, "kvec_l2_ref: missing entry reference");
    return true;
  }
  std::shared_lock<std::shared_mutex> lock(ctx->user()->store->mutex);
  for (const KVecEntry &entry : ctx->user()->store->entries) {
    if (entry.key_ref == *key_ref) {
      if (delete_mark &&
          entry.delete_trx->load() == static_cast<uint64_t>(trx_ref)) {
        ++g_repeat_mark_count;
      }
      entry.delete_trx->store(delete_mark ? static_cast<uint64_t>(trx_ref) : 0);
      break;
    }
  }
  return false;
}

// Same removal rule as kvec_purge, by entry reference. An entry that is already
// gone is not an error.
static bool kvec_ref_purge(IdxCtx *ctx, const Index & /*index*/,
                           Segment::TrxRef trx_ref,
                           IndexScanKey::KeyPartRef *key_ref,
                           IndexScanKey::KeyPartData * /*key_columns*/,
                           IndexScanKey::KeyPartData * /*pkey_columns*/,
                           char *err, uint32_t err_len) {
  if (key_ref == nullptr || *key_ref == 0) {
    snprintf(err, err_len, "kvec_l2_ref: missing entry reference");
    return true;
  }
  const auto trx = static_cast<uint64_t>(trx_ref);
  std::unique_lock<std::shared_mutex> lock(ctx->user()->store->mutex);
  auto &entries = ctx->user()->store->entries;
  const auto matches = [&](const KVecEntry &entry) {
    if (entry.key_ref != *key_ref) return false;
    const uint64_t del = entry.delete_trx->load();
    return del == trx || (del == 0 && static_cast<uint64_t>(entry.trx) == trx);
  };
  const auto last = std::remove_if(entries.begin(), entries.end(), matches);
  g_entry_count -= static_cast<long long>(entries.end() - last);
  entries.erase(last, entries.end());
  return false;
}

// A KNN scan carries the fn_id of the ORDER profile function the query uses
// as its key's profile function ID. Every profile here registers the helper
// computing the same distance under the same fn_id as the ORDER function, so
// the scan ranks with helper(profile_function_id). The range fixture uses no
// profile function and handles its equality key directly.

// The kvec_native index type has an L2 and a cosine profile. Its scan reads
// the bound profile's name and computes that metric itself (see kvec_begin),
// which is how an index replaces per-call helper dispatch with its own kernel.
// Other profiles rank through the profile's distance helper.
static constexpr const char kKVecIndexNative[] = "kvec_native";
static constexpr const char kKVecProfileNativeL2[] = "kvec_profile_native_l2";
static constexpr const char kKVecProfileNativeCos[] = "kvec_profile_native_cos";

static bool kvec_begin(IdxCtx *ctx, const Index &index, MtrCtx::Ref /*mctx*/,
                       const IndexScanDesc &scan_desc, Index::Cursor *cursor,
                       bool *eof, char *err, uint32_t err_len) {
  *cursor = nullptr;
  *eof = true;
  ++g_scan_begin_count;

  if (scan_desc.num_keys() != 1) {
    snprintf(err, err_len, "kvec_l2: only single-key KNN scans supported");
    return true;
  }
  const IndexScanKey scan_key = scan_desc[0];
  const uint32_t fn_id = scan_key.profile_function_id();
  if (fn_id > 2 || scan_key.num_columns() != 1 || !scan_key.is_bounded() ||
      scan_key[0].data == nullptr) {
    snprintf(err, err_len, "kvec_l2: bad KNN query key");
    return true;
  }
  // The query key is a full persisted KVECTOR value [ref placeholder][floats].
  const IndexScanKey::KeyPartData &query = scan_key[0];

  double (*native_distance)(const unsigned char *, const unsigned char *) =
      nullptr;
  const char *profile_name = index.profile_name(kKeyPos);
  if (strcmp(profile_name, kKVecProfileNativeL2) == 0) {
    native_distance = l2_distance_floats;
  } else if (strcmp(profile_name, kKVecProfileNativeCos) == 0) {
    native_distance = cosine_distance_floats;
  }
  if (native_distance != nullptr) {
    if (query.length < kFieldSize) {
      snprintf(err, err_len, "kvec_l2: query key too short");
      return true;
    }
    ++g_native_scan_count;
  }

  // Rank every stored col_ref by exact distance. A kvec_native profile's
  // metric is computed here; otherwise it is computed by dispatching the
  // registered profile HELPER VDF (index.helper) -- exercising the real
  // protocol-3 profile dispatch on server-resolved column data.
  struct Hit {
    IndexScanKey::KeyPartRef ref;
    const PrimaryKey *pkey;  // points into ctx entries
    uint64_t key_ref;
    Segment::TrxRef trx;
    std::shared_ptr<std::atomic<uint64_t>> delete_trx;
    double distance;
  };
  std::vector<Hit> hits;
  // Shared lock: readers don't block each other, but they exclude a concurrent
  // insert mutating entries (mirrors vsql-vector's shared_lock on reads). Held
  // for the whole scan of the list -- and keeps the rowid pointers valid.
  std::shared_lock<std::shared_mutex> lock(ctx->user()->store->mutex);
  const auto &entries = ctx->user()->store->entries;
  hits.reserve(entries.size());

  // get_key_data is caller-provides-buffer: raw.data points at a buffer of at
  // least get_max_col_len(key_pos) bytes and raw.length is that capacity; the
  // server writes the full persisted [8-byte ref][floats] value into it and
  // sets raw.length to the actual length. So stored is a complete VDF operand
  // matching the query key -- nothing to reassemble. Sized via get_max_col_len,
  // exactly like vsql-vector.
  const uint32_t max_col_len = index.get_max_col_len(kKeyPos);
  std::vector<unsigned char> stored(max_col_len);
  // A consistent read has a read view and gets only the entries visible under
  // it. A locking read has none and gets every entry; scan_validate rejects the
  // stale ones after the row is locked.
  const auto read_view = scan_desc.read_view();
  for (const KVecEntry &entry : entries) {
    if (read_view != nullptr) {
      // Skip an entry whose deletion is visible to the read view.
      const uint64_t del = entry.delete_trx->load();
      if (del != 0 && index.is_trx_visible(read_view, del)) continue;
      // Skip an entry whose insertion is not visible to the read view.
      if (!index.is_trx_visible(read_view, entry.trx)) continue;
    }
    IndexScanKey::KeyPartData raw;
    raw.data = stored.data();
    raw.length = max_col_len;
    if (index.get_key_data(kKeyPos, entry.ref, &raw)) {
      snprintf(err, err_len, "kvec_l2: get_key_data failed: %s",
               index.get_error());
      return true;
    }
    const IndexScanKey::KeyPartData stored_val{stored.data(), raw.length};

    // The range fixture has no profile function. It returns only byte-identical
    // values so the handler receives a valid equality range result.
    if (fn_id == 0 &&
        (stored_val.length != query.length ||
         std::memcmp(stored_val.data, query.data, query.length) != 0)) {
      continue;
    }

    // helper() returns void: the ABI's helper_fn has no error channel, so a
    // distance computation that fails server-side cannot be detected here and
    // leaves d at 0.0, ranking that row as the nearest neighbour. Giving
    // helper_fn an error return is a separate ABI change; until then a failing
    // helper silently corrupts the ordering.
    double d = 0.0;
    if (native_distance != nullptr) {
      if (raw.length < kFieldSize) {
        snprintf(err, err_len, "kvec_l2: stored value too short");
        return true;
      }
      d = native_distance(query.data + kRefSize, stored.data() + kRefSize);
    } else if (fn_id != 0) {
      index.helper<double>(kKeyPos, fn_id, &d, query, stored_val);
    }
    hits.push_back(Hit{entry.ref, &entry.pkey, entry.key_ref, entry.trx,
                       entry.delete_trx, d});
  }

  std::sort(hits.begin(), hits.end(), [](const Hit &a, const Hit &b) {
    if (a.distance < b.distance) return true;
    if (a.distance > b.distance) return false;
    return a.ref < b.ref;
  });

  // Return every ranked hit unless the server says the limit is exact. The
  // server owns the final LIMIT/OFFSET and any WHERE filter above this scan; it
  // needs the whole distance-ordered pool to slice from. Truncating to the raw
  // limit would starve those operators -- an OFFSET or a filter would drop rows
  // the scan never handed up. If the limit is exact, nothing above this scan
  // drops rows, so stop at the limit like a real index. A server that wrongly
  // claims an exact limit then returns too few rows, which a test can see.
  // (A real index may also cap the pool for cost.)
  if (scan_desc.is_limit_exact() && scan_desc.limit() != 0 &&
      hits.size() > scan_desc.limit()) {
    hits.erase(hits.begin() + scan_desc.limit(), hits.end());
  }
  auto *c = new (std::nothrow) KVecCursor();
  if (c == nullptr) {
    snprintf(err, err_len, "kvec_l2: out of memory allocating cursor");
    return true;
  }
  // Copy each hit's primary key into the cursor (still under the shared lock,
  // so the pointers into entries are valid). The cursor outlives the lock, so
  // it must own the bytes.
  for (const Hit &hit : hits) {
    c->results.push_back(KVecCursor::Result{hit.ref, *hit.pkey, hit.key_ref,
                                            hit.trx, hit.delete_trx});
  }

  ++g_open_cursor_count;
  *cursor = c;
  *eof = c->results.empty();
  return false;
}

static bool kvec_position(Index::Cursor cursor, Index::CursorOp op, bool *eof,
                          char * /*err*/, uint32_t /*err_len*/) {
  auto *c = static_cast<KVecCursor *>(cursor);
  if (op == Index::CursorOp::Next && c->pos < c->results.size()) ++c->pos;
  *eof = c->pos >= c->results.size();
  return false;
}

static bool kvec_fetch(Index::Cursor cursor, IndexScanKey::KeyPartRef *key_ref,
                       IndexScanKey::KeyPartRef *key_column_refs,
                       IndexScanKey::KeyPartData * /*key_columns*/,
                       IndexScanKey::KeyPartData *pkey_columns,
                       Segment::TrxRef *trx_ref, char *err, uint32_t err_len) {
  auto *c = static_cast<KVecCursor *>(cursor);
  if (c->pos >= c->results.size()) {
    snprintf(err, err_len, "kvec_l2: fetch past end of cursor");
    return true;
  }
  ++g_scan_fetch_count;
  const KVecCursor::Result &res = c->results[c->pos];
  if (key_ref != nullptr) *key_ref = res.key_ref != 0 ? res.key_ref : res.ref;
  if (trx_ref != nullptr) *trx_ref = res.trx;
  // Single key column (kKeyPos): its col_ref is the stored vector reference.
  if (key_column_refs != nullptr) key_column_refs[kKeyPos] = res.ref;

  // The index owns the row identity: return the primary key stored at insert
  // (all parts), so the server resolves the row directly from pkey_columns.
  for (size_t i = 0; i < res.pkey.size(); i++) {
    static const unsigned char kEmpty[] = "";
    const bool empty = res.pkey[i].empty();
    pkey_columns[i] =
        IndexScanKey::KeyPartData{empty ? kEmpty : res.pkey[i].data(),
                                  static_cast<uint32_t>(res.pkey[i].size())};
  }
  return false;
}

static bool kvec_save(Index::Cursor /*cursor*/, char * /*err*/,
                      uint32_t /*err_len*/) {
  return false;
}

static bool kvec_validate(Index::Cursor cursor, Segment::TrxRef trx_ref,
                          bool *valid, char * /*err*/, uint32_t /*err_len*/) {
  // The entry is valid if it was created by trx_ref and has not been marked as
  // deleted, for example by an update of the key column.
  auto *c = static_cast<KVecCursor *>(cursor);
  if (c->pos >= c->results.size()) {
    *valid = false;
    return false;
  }
  const KVecCursor::Result &res = c->results[c->pos];
  *valid = res.trx == trx_ref && res.delete_trx->load() == 0;
  return false;
}

static bool kvec_restore(Index::Cursor cursor, MtrCtx::Ref /*mctx*/, bool *eof,
                         char * /*err*/, uint32_t /*err_len*/) {
  // The cursor is fully in-memory (no mtr dependency), so the scan resumes from
  // its saved position; report EOF only if that position is past the last hit.
  auto *c = static_cast<KVecCursor *>(cursor);
  *eof = c->pos >= c->results.size();
  return false;
}

static void kvec_end(Index::Cursor *cursor) {
  if (*cursor != nullptr) --g_open_cursor_count;
  delete static_cast<KVecCursor *>(*cursor);
  *cursor = nullptr;
}

// ============================================================================
// Names
// ============================================================================

static constexpr const char kKVectorType[] = "kvector";
static constexpr const char kKVecIndexL2[] = "kvec_l2";
static constexpr const char kKVecProfileL2[] = "kvec_profile_l2";
static constexpr const char kKVecL2Func[] = "kvec_l2_distance";

// A second index type + profile binding a different metric (cosine). The
// optimizer must tie an ORDER BY distance function to the index type whose
// profile actually binds it: a cosine ORDER BY may only drive a kvec_cos
// index, never a kvec_l2 (L2) one. knn_profile_mismatch exercises the negative
// case (a cosine ORDER BY must not drive an L2-only table); knn_cos_index
// exercises the positive case (a kvec_cos index serving a cosine KNN query).
// A third index type that declares REF_LOOKUP (and no HAS_ROW_REF), the way a
// real HNSW index does. The server keeps the entry reference in the mapping
// B-tree and passes it to mark_delete and purge, so DML and rollback take the
// reference lookup path. It has its own L2 function and profile.
static constexpr const char kKVecIndexL2Ref[] = "kvec_l2_ref";
static constexpr const char kKVecProfileL2Ref[] = "kvec_profile_l2_ref";
static constexpr const char kKVecL2RefFunc[] = "kvec_l2_ref_distance";
static constexpr const char kKVecIndexCos[] = "kvec_cos";
static constexpr const char kKVecProfileCos[] = "kvec_profile_cos";
static constexpr const char kKVecCosFunc[] = "kvec_cos_distance";

// The REF_LOOKUP storage of kvec_l2_ref, bound to the kvec_l2_distance function
// so the same queries run against both storage models. Not default_for_type,
// so a test names it explicitly:
// (v kvec_profile_l2_btree) USING EXTENDED(...kvec_l2_btree).
static constexpr const char kKVecIndexL2Btree[] = "kvec_l2_btree";
static constexpr const char kKVecProfileL2Btree[] = "kvec_profile_l2_btree";

// An index type whose profile binds two ORDER functions, L2 (fn_id 1) and
// cosine (fn_id 2), so a KNN scan must rank by the one the query uses. Not
// default_for_type, so a test names it explicitly:
// (v kvec_profile_multi) USING EXTENDED(...kvec_multi).
static constexpr const char kKVecIndexMulti[] = "kvec_multi";
static constexpr const char kKVecProfileMulti[] = "kvec_profile_multi";
static constexpr const char kKVecIndexRange[] = "kvec_range";
static constexpr const char kKVecProfileRange[] = "kvec_profile_range";

// ============================================================================
// Type + column-store registration
// ============================================================================

constexpr auto KVECTOR = vsql::make_type<kKVectorType>()
                             .persisted_length(kFieldSize)
                             .max_decode_buffer_length(DECODE_BUFFER_SIZE<256>)
                             .from_string<&kvector_from_string>()
                             .from_binary<&kvector_from_binary>()
                             .to_string<&kvector_to_string>()
                             .to_binary<&kvector_to_binary>()
                             .compare<&kvector_compare>()
                             .intrinsic_default_str("[0,0,0,0]")
                             .build();

static constexpr auto kKVectorStorage =
    make_column_store<KVecColCtx>(KVECTOR)
        .create<&kvec_col_create>()
        .drop<&kvec_col_drop>()
        .load<&kvec_col_load>()
        .insert<&kvec_col_insert>()
        .select<&kvec_col_select>()
        .mark_delete<&kvec_col_mark_delete>()
        .purge<&kvec_col_purge>()
        .build();

// ============================================================================
// Index type registration (HAS_COLUMN_REF -- the real surface)
// ============================================================================

// clang-format off
static constexpr auto KVEC_STORE_INDEX =
    make_index_type<kKVecIndexL2, KVecIndexCtx>()
        .lifecycle()
            .create<&kvec_create>()
            .load<&kvec_load>()
            .drop<&kvec_drop>()

        .dml()
            .insert<&kvec_insert>()
            .mark_delete<&kvec_mark_delete>()
            .purge<&kvec_purge>()

        .scan()
            .begin<&kvec_begin>()
            .position<&kvec_position>()
            .fetch<&kvec_fetch>()
            .validate<&kvec_validate>()
            .save<&kvec_save>()
            .restore<&kvec_restore>()
            .end<&kvec_end>()

        .global()
            .capabilities(Index::Support::KNN)
            .storage_props(Index::Storage::HAS_COLUMN_REF |
                           Index::Storage::HAS_ROW_REF)

        .build();
// clang-format on

// clang-format off
static constexpr auto KVEC_STORE_REF_INDEX =
    make_index_type<kKVecIndexL2Ref, KVecIndexCtx>()
        .lifecycle()
            .create<&kvec_create>()
            .load<&kvec_load>()
            .drop<&kvec_drop>()

        .dml()
            .insert<&kvec_ref_insert>()
            .mark_delete<&kvec_ref_mark_delete>()
            .purge<&kvec_ref_purge>()

        .scan()
            .begin<&kvec_begin>()
            .position<&kvec_position>()
            .fetch<&kvec_fetch>()
            .validate<&kvec_validate>()
            .save<&kvec_save>()
            .restore<&kvec_restore>()
            .end<&kvec_end>()

        .global()
            .capabilities(Index::Support::KNN)
            .storage_props(Index::Storage::HAS_COLUMN_REF |
                           Index::Storage::REF_LOOKUP)

        .build();
// clang-format on

// A second index type so the cosine profile has a valid index to bind to. It
// reuses the same generic lifecycle/DML/scan callbacks as the L2 index -- its
// only purpose is to be a distinct profile target, so a cosine ORDER BY is
// recognized only against a kvec_cos index, never a kvec_l2 (L2) one.
// clang-format off
static constexpr auto KVEC_STORE_COS_INDEX =
    make_index_type<kKVecIndexCos, KVecIndexCtx>()
        .lifecycle()
            .create<&kvec_create>()
            .load<&kvec_load>()
            .drop<&kvec_drop>()

        .dml()
            .insert<&kvec_insert>()
            .mark_delete<&kvec_mark_delete>()
            .purge<&kvec_purge>()

        .scan()
            .begin<&kvec_begin>()
            .position<&kvec_position>()
            .fetch<&kvec_fetch>()
            .validate<&kvec_validate>()
            .save<&kvec_save>()
            .restore<&kvec_restore>()
            .end<&kvec_end>()

        .global()
            .capabilities(Index::Support::KNN)
            .storage_props(Index::Storage::HAS_COLUMN_REF |
                           Index::Storage::HAS_ROW_REF)

        .build();
// clang-format on

// Same callbacks and storage as kvec_l2_ref, a distinct profile target.
// clang-format off
static constexpr auto KVEC_STORE_BTREE_INDEX =
    make_index_type<kKVecIndexL2Btree, KVecIndexCtx>()
        .lifecycle()
            .create<&kvec_create>()
            .load<&kvec_load>()
            .drop<&kvec_drop>()

        .dml()
            .insert<&kvec_ref_insert>()
            .mark_delete<&kvec_ref_mark_delete>()
            .purge<&kvec_ref_purge>()

        .scan()
            .begin<&kvec_begin>()
            .position<&kvec_position>()
            .fetch<&kvec_fetch>()
            .validate<&kvec_validate>()
            .save<&kvec_save>()
            .restore<&kvec_restore>()
            .end<&kvec_end>()

        .global()
            .capabilities(Index::Support::KNN)
            .storage_props(Index::Storage::HAS_COLUMN_REF |
                           Index::Storage::REF_LOOKUP)

        .build();
// clang-format on

// The two-metric variant: same callbacks and storage as kvec_l2, only its
// profile differs (kvec_profile_multi).
// clang-format off
static constexpr auto KVEC_STORE_MULTI_INDEX =
    make_index_type<kKVecIndexMulti, KVecIndexCtx>()
        .lifecycle()
            .create<&kvec_create>()
            .load<&kvec_load>()
            .drop<&kvec_drop>()

        .dml()
            .insert<&kvec_insert>()
            .mark_delete<&kvec_mark_delete>()
            .purge<&kvec_purge>()

        .scan()
            .begin<&kvec_begin>()
            .position<&kvec_position>()
            .fetch<&kvec_fetch>()
            .validate<&kvec_validate>()
            .save<&kvec_save>()
            .restore<&kvec_restore>()
            .end<&kvec_end>()

        .global()
            .capabilities(Index::Support::KNN)
            .storage_props(Index::Storage::HAS_COLUMN_REF |
                           Index::Storage::HAS_ROW_REF)

        .build();
// clang-format on

// Range-capable fixture used to exercise keyed non-KNN equality reads.
// clang-format off
static constexpr auto KVEC_STORE_RANGE_INDEX =
    make_index_type<kKVecIndexRange, KVecIndexCtx>()
        .lifecycle()
            .create<&kvec_create>()
            .load<&kvec_load>()
            .drop<&kvec_drop>()

        .dml()
            .insert<&kvec_insert>()
            .mark_delete<&kvec_mark_delete>()
            .purge<&kvec_purge>()

        .scan()
            .begin<&kvec_begin>()
            .position<&kvec_position>()
            .fetch<&kvec_fetch>()
            .validate<&kvec_validate>()
            .save<&kvec_save>()
            .restore<&kvec_restore>()
            .end<&kvec_end>()

        .global()
            .capabilities(Index::Support::RANGE_SCAN)
            .storage_props(Index::Storage::HAS_COLUMN_REF |
                           Index::Storage::HAS_ROW_REF)

        .build();
// clang-format on

// clang-format off
static constexpr auto KVEC_STORE_NATIVE_INDEX =
    make_index_type<kKVecIndexNative, KVecIndexCtx>()
        .lifecycle()
            .create<&kvec_create>()
            .load<&kvec_load>()
            .drop<&kvec_drop>()

        .dml()
            .insert<&kvec_insert>()
            .mark_delete<&kvec_mark_delete>()
            .purge<&kvec_purge>()

        .scan()
            .begin<&kvec_begin>()
            .position<&kvec_position>()
            .fetch<&kvec_fetch>()
            .validate<&kvec_validate>()
            .save<&kvec_save>()
            .restore<&kvec_restore>()
            .end<&kvec_end>()

        .global()
            .capabilities(Index::Support::KNN)
            .storage_props(Index::Storage::HAS_COLUMN_REF |
                           Index::Storage::HAS_ROW_REF)

        .build();
// clang-format on

// ============================================================================
// Distance function + profile
// ============================================================================

// The distance VDF operates on two full persisted KVECTOR values; skip the
// 8-byte ref prefix and compute L2 over the floats, like SVECTOR's distance.
static void kvec_l2_distance_fn(vsql::CustomArg a, vsql::CustomArg b,
                                vsql::RealResult out) {
  if (a.is_null() || b.is_null()) {
    out.error("kvec_l2_distance: operand must not be NULL");
    return;
  }
  auto va = a.value();
  auto vb = b.value();
  if (va.size() < kFieldSize || vb.size() < kFieldSize) {
    out.error("kvec_l2_distance: operand too short");
    return;
  }
  out.set(l2_distance_floats(va.data() + kRefSize, vb.data() + kRefSize));
}

static void kvec_scan_begin_count(vsql::IntResult out) {
  out.set(g_scan_begin_count.load());
}
static void kvec_native_scan_count(vsql::IntResult out) {
  out.set(g_native_scan_count.load());
}
static void kvec_scan_fetch_count(vsql::IntResult out) {
  out.set(g_scan_fetch_count.load());
}
static void kvec_insert_count(vsql::IntResult out) {
  out.set(g_insert_count.load());
}
static void kvec_entry_count(vsql::IntResult out) {
  out.set(g_entry_count.load());
}
static void kvec_repeat_mark_count(vsql::IntResult out) {
  out.set(g_repeat_mark_count.load());
}
static void kvec_open_cursors(vsql::IntResult out) {
  out.set(g_open_cursor_count.load());
}
// Reset all observability counters to 0 (for a clean per-test baseline).
// Returns 0; the return exists only because a SQL function must return a value.
static void kvec_reset_counters(vsql::IntResult out) {
  g_scan_begin_count.store(0);
  g_scan_fetch_count.store(0);
  g_insert_count.store(0);
  g_native_scan_count.store(0);
  out.set(0);
}

// KVEC_L2_FN is a normal SQL VDF: registered via .func() below and bound into
// the profile with with_function(). KVEC_L2_HELPER_FN is the same function
// declared as an index helper for with_helper().
static constexpr auto KVEC_L2_FN =
    vsql::make_func<&kvec_l2_distance_fn>(kKVecL2Func)
        .returns(vsql::REAL)
        .param(KVECTOR)
        .param(KVECTOR)
        .deterministic()
        .build();

static constexpr auto KVEC_L2_HELPER_FN =
    make_index_function<&kvec_l2_distance_fn>(kKVecL2Func)
        .returns(vsql::REAL)
        .param(KVECTOR)
        .param(KVECTOR)
        .deterministic()
        .build();

static const auto KVEC_L2_PROFILE =
    make_index_profile(kKVecProfileL2)
        .for_type(kKVectorType)
        .using_index(kKVecIndexL2)
        .with_function<KVEC_L2_FN>(1, FunctionKind::Order)
        .with_helper<KVEC_L2_HELPER_FN>(1)
        .ordering(Index::Ordering::ASC)
        .default_for_type(true)
        .build();

static constexpr auto KVEC_L2_REF_FN =
    vsql::make_func<&kvec_l2_distance_fn>(kKVecL2RefFunc)
        .returns(vsql::REAL)
        .param(KVECTOR)
        .param(KVECTOR)
        .deterministic()
        .build();

static constexpr auto KVEC_L2_REF_HELPER_FN =
    make_index_function<&kvec_l2_distance_fn>(kKVecL2RefFunc)
        .returns(vsql::REAL)
        .param(KVECTOR)
        .param(KVECTOR)
        .deterministic()
        .build();

// Not default_for_type: L2 owns it.
static const auto KVEC_L2_REF_PROFILE =
    make_index_profile(kKVecProfileL2Ref)
        .for_type(kKVectorType)
        .using_index(kKVecIndexL2Ref)
        .with_function<KVEC_L2_REF_FN>(1, FunctionKind::Order)
        .with_helper<KVEC_L2_REF_HELPER_FN>(1)
        .ordering(Index::Ordering::ASC)
        .build();

// Same L2 function and helper as kvec_profile_l2, bound to the kvec_l2_btree
// index type.
static const auto KVEC_L2_BTREE_PROFILE =
    make_index_profile(kKVecProfileL2Btree)
        .for_type(kKVectorType)
        .using_index(kKVecIndexL2Btree)
        .with_function<KVEC_L2_FN>(1, FunctionKind::Order)
        .with_helper<KVEC_L2_HELPER_FN>(1)
        .ordering(Index::Ordering::ASC)
        .build();

// Cosine metric, bound to the kvec_cos index (NOT kvec_l2). Not
// default_for_type -- a type may have only one default profile, and L2 owns it.
static void kvec_cos_distance_fn(vsql::CustomArg a, vsql::CustomArg b,
                                 vsql::RealResult out) {
  if (a.is_null() || b.is_null()) {
    out.error("kvec_cos_distance: operand must not be NULL");
    return;
  }
  auto va = a.value();
  auto vb = b.value();
  if (va.size() < kFieldSize || vb.size() < kFieldSize) {
    out.error("kvec_cos_distance: operand too short");
    return;
  }
  out.set(cosine_distance_floats(va.data() + kRefSize, vb.data() + kRefSize));
}

static constexpr auto KVEC_COS_FN =
    vsql::make_func<&kvec_cos_distance_fn>(kKVecCosFunc)
        .returns(vsql::REAL)
        .param(KVECTOR)
        .param(KVECTOR)
        .deterministic()
        .build();

static constexpr auto KVEC_COS_HELPER_FN =
    make_index_function<&kvec_cos_distance_fn>(kKVecCosFunc)
        .returns(vsql::REAL)
        .param(KVECTOR)
        .param(KVECTOR)
        .deterministic()
        .build();

static const auto KVEC_COS_PROFILE =
    make_index_profile(kKVecProfileCos)
        .for_type(kKVectorType)
        .using_index(kKVecIndexCos)
        .with_function<KVEC_COS_FN>(1, FunctionKind::Order)
        .with_helper<KVEC_COS_HELPER_FN>(1)
        .ordering(Index::Ordering::ASC)
        .build();

// Both metrics on one index type: each ORDER function's helper is registered
// under the same fn_id, which kvec_begin relies on.
static const auto KVEC_MULTI_PROFILE =
    make_index_profile(kKVecProfileMulti)
        .for_type(kKVectorType)
        .using_index(kKVecIndexMulti)
        .with_function<KVEC_L2_FN>(1, FunctionKind::Order)
        .with_function<KVEC_COS_FN>(2, FunctionKind::Order)
        .with_helper<KVEC_L2_HELPER_FN>(1)
        .with_helper<KVEC_COS_HELPER_FN>(2)
        .ordering(Index::Ordering::ASC)
        .build();

static const auto KVEC_RANGE_PROFILE =
    make_index_profile(kKVecProfileRange)
        .for_type(kKVectorType)
        .using_index(kKVecIndexRange)
        .ordering(Index::Ordering::ASC)
        .build();

static const auto KVEC_NATIVE_L2_PROFILE =
    make_index_profile(kKVecProfileNativeL2)
        .for_type(kKVectorType)
        .using_index(kKVecIndexNative)
        .with_function<KVEC_L2_FN>(1, FunctionKind::Order)
        .with_helper<KVEC_L2_HELPER_FN>(1)
        .ordering(Index::Ordering::ASC)
        .build();

static const auto KVEC_NATIVE_COS_PROFILE =
    make_index_profile(kKVecProfileNativeCos)
        .for_type(kKVectorType)
        .using_index(kKVecIndexNative)
        .with_function<KVEC_COS_FN>(1, FunctionKind::Order)
        .with_helper<KVEC_COS_HELPER_FN>(1)
        .ordering(Index::Ordering::ASC)
        .build();

// ============================================================================
// Extension entry point
// ============================================================================

static auto STORAGE = StorageCapability{};
static auto COLUMN_STORE =
    ColumnStoreCapability().column_store(kKVectorStorage);
static auto INDEX_TYPE = IndexTypeCapability()
                             .index_type(KVEC_STORE_INDEX)
                             .index_type(KVEC_STORE_REF_INDEX)
                             .index_type(KVEC_STORE_COS_INDEX)
                             .index_type(KVEC_STORE_BTREE_INDEX)
                             .index_type(KVEC_STORE_MULTI_INDEX)
                             .index_type(KVEC_STORE_RANGE_INDEX)
                             .index_type(KVEC_STORE_NATIVE_INDEX);
static auto INDEX_PROFILE = IndexProfileCapability()
                                .index_profile(KVEC_L2_PROFILE)
                                .index_profile(KVEC_L2_REF_PROFILE)
                                .index_profile(KVEC_COS_PROFILE)
                                .index_profile(KVEC_L2_BTREE_PROFILE)
                                .index_profile(KVEC_MULTI_PROFILE)
                                .index_profile(KVEC_RANGE_PROFILE)
                                .index_profile(KVEC_NATIVE_L2_PROFILE)
                                .index_profile(KVEC_NATIVE_COS_PROFILE);

using namespace vsql;

VEF_GENERATE_ENTRY_POINTS(
    make_extension()
        .with(STORAGE)
        .with(COLUMN_STORE)
        .with(INDEX_TYPE)
        .with(INDEX_PROFILE)
        .type(KVECTOR)
        // Also register the distance function as a plain SQL VDF so it is
        // callable in the ORDER BY (same fn pointer as the index function).
        .func(KVEC_L2_FN)
        .func(KVEC_L2_REF_FN)
        .func(KVEC_COS_FN)
        .func(make_func<&kvec_scan_begin_count>("kvec_scan_begin_count")
                  .returns(INT)
                  .no_params()
                  .build())
        .func(make_func<&kvec_native_scan_count>("kvec_native_scan_count")
                  .returns(INT)
                  .no_params()
                  .build())
        .func(make_func<&kvec_scan_fetch_count>("kvec_scan_fetch_count")
                  .returns(INT)
                  .no_params()
                  .build())
        .func(make_func<&kvec_insert_count>("kvec_insert_count")
                  .returns(INT)
                  .no_params()
                  .build())
        .func(make_func<&kvec_entry_count>("kvec_entry_count")
                  .returns(INT)
                  .no_params()
                  .build())
        .func(make_func<&kvec_repeat_mark_count>("kvec_repeat_mark_count")
                  .returns(INT)
                  .no_params()
                  .build())
        .func(make_func<&kvec_open_cursors>("kvec_open_cursors")
                  .returns(INT)
                  .no_params()
                  .build())
        .func(make_func<&kvec_reset_counters>("kvec_reset_counters")
                  .returns(INT)
                  .no_params()
                  .build()))
