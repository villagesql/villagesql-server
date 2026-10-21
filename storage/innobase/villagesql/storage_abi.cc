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

// C ABI implementation for InnoDB storage interface

#include <cstdio>
#include <cstring>
#include <iterator>
#include <new>

#include <current_thd.h>

#include "buf0buf.h"
#include "fil0fil.h"
#include "fil0types.h"
#include "fsp0fsp.h"
#include "handler/ha_innodb.h"
#include "log0chkp.h"
#include "log0ddl.h"
#include "mach0data.h"
#include "mtr0log.h"
#include "mtr0mtr.h"
#include "page0page.h"
#include "trx0trx.h"
#include "ut0dbg.h"

#include "log_ddl.h"
#include "villagesql/sdk/include/villagesql/abi/preview/storage.h"

// Lookup table mapping ABI latch types (VEF_STORAGE_PAGE_LATCH_*)
// to corresponding InnoDB RW latch modes. ABI latch values are
// contiguous integers starting at 0.
static constexpr std::array<ulint, 4> kInnodbLatch{
    RW_NO_LATCH,  // VEF_STORAGE_PAGE_LATCH_NONE
    RW_S_LATCH,   // VEF_STORAGE_PAGE_LATCH_SHARED
    RW_SX_LATCH,  // VEF_STORAGE_PAGE_LATCH_SHARED_EXCLUSIVE
    RW_X_LATCH    // VEF_STORAGE_PAGE_LATCH_EXCLUSIVE
};

static ulint abi_to_innodb_latch(vef_storage_latch_t latch) {
  const auto idx = static_cast<size_t>(latch);
  if (latch < 0 || idx >= kInnodbLatch.size()) {
    return RW_NO_LATCH;
  }
  return kInnodbLatch[idx];
}

// Mini-Transaction Interface Implementation

// A temporary tablespace is not redo logged. An mtr started by the extension
// does not know its space until it loads a page, which must precede any write,
// so the mode is switched there.
static void disable_redo_if_temporary(vef_storage_space_ref_t space_ref,
                                      mtr_t *mtr) {
  if (fsp_is_system_temporary(space_ref) &&
      mtr->get_log_mode() == MTR_LOG_ALL) {
    mtr->set_log_mode(MTR_LOG_NO_REDO);
  }
}

// Starts a mini-transaction on the space.
static void start_mtr(vef_storage_space_ref_t space_ref, mtr_t *mtr) {
  mtr->start();
  disable_redo_if_temporary(space_ref, mtr);
}

// Zeroes the bytes of a new page from offset begin to offset end. Other
// tablespaces give a new page zero filled, but InnoDB does not zero one in a
// temporary tablespace (fsp_init_file_page_low), so a page freed by an earlier
// temporary table keeps its bytes. The page is modified in the caller's
// mini-transaction, which is not redo logged for a temporary tablespace.
static void zero_if_temporary(buf_block_t *block, ulint begin, ulint end) {
  if (fsp_is_system_temporary(block->page.id.space())) {
    memset(buf_block_get_frame(block) + begin, 0, end - begin);
  }
}

extern "C" vef_storage_mtr_ref_t vef_storage_mtr_start(
    void *buffer, uint32_t buffer_size, uint32_t *required_size,
    uint32_t *required_alignment, char *error_msg, uint32_t error_msg_len) {
  constexpr uint32_t mtr_size = sizeof(mtr_t);
  constexpr uint32_t mtr_alignment = alignof(mtr_t);

  if (required_size != nullptr) {
    *required_size = mtr_size;
  }

  if (required_alignment != nullptr) {
    *required_alignment = mtr_alignment;
  }

  if (buffer == nullptr) {
    return nullptr;
  }

  if (buffer_size < mtr_size) {
    if (error_msg != nullptr && error_msg_len > 0) {
      snprintf(error_msg, error_msg_len,
               "Buffer too small: need %u bytes, got %u", mtr_size,
               buffer_size);
    }
    return nullptr;
  }

  // Check alignment
  static_assert((mtr_alignment & (mtr_alignment - 1)) == 0,
                "mtr_alignment must be power of two");

  auto addr = reinterpret_cast<std::uintptr_t>(buffer);
  if ((addr & (mtr_alignment - 1)) != 0) {
    if (error_msg != nullptr && error_msg_len > 0) {
      snprintf(error_msg, error_msg_len,
               "Buffer misaligned: need %u-byte alignment", mtr_alignment);
    }
    return nullptr;
  }

  // Placement new to construct mtr_t in the provided buffer
  mtr_t *mtr = new (buffer) mtr_t();
  mtr->start();

  return static_cast<vef_storage_mtr_ref_t>(mtr);
}

extern "C" void vef_storage_mtr_commit(vef_storage_mtr_ref_t ref) {
  if (ref == nullptr) {
    return;
  }

  mtr_t *mtr = static_cast<mtr_t *>(ref);
  mtr->commit();
  mtr->~mtr_t();
}

// Storage Segment Interface Implementation

// Segment root page layout: |N|seg-1..seg-N|marker|DATA|. The marker holds the
// FSEG_ID of the first segment, which is unique and never reused in a
// tablespace. It identifies the owner of the root page for DDL log replay and
// is zero once the segments are freed. The headers of segments not yet created
// are zeroed, so a drop after a partial create skips them.
static uint16_t vef_segment_header_offset(uint8_t seg_no) {
  return VEF_STORAGE_PAGE_HEADER_SIZE + VEF_STORAGE_SEGMENT_NUM_SEGMENTS_SIZE +
         seg_no * VEF_STORAGE_SEGMENT_HEADER_SIZE;
}

static uint16_t vef_segment_marker_offset(uint8_t num_segments) {
  return vef_segment_header_offset(num_segments);
}

static constexpr uint32_t kMaxSegmentHeadersSize =
    255 * VEF_STORAGE_SEGMENT_HEADER_SIZE;
static const unsigned char kZeroHeaders[kMaxSegmentHeadersSize] = {};

// Starts an mtr for page work in the tablespace. Temporary tablespaces are not
// redo logged.
static void vef_segment_mtr_start(mtr_t *mtr, space_id_t space_id) {
  mtr->start();
  if (fsp_is_system_temporary(space_id) || fsp_is_session_temporary(space_id)) {
    mtr->set_log_mode(MTR_LOG_NO_REDO);
  }
}

// The trx of the current statement, used for DDL logging. Null if the caller
// has no trx, in which case the segments are not DDL logged.
static trx_t *vef_ddl_trx(vef_storage_trx_ref_t trx_ref [[maybe_unused]]) {
  THD *thd = current_thd;
  if (thd == nullptr) return nullptr;
  trx_t *trx = thd_to_trx(thd);
  ut_ad(trx == nullptr || trx->id == trx_ref);
  return trx;
}

extern "C" int vef_storage_segment_create(
    vef_storage_space_ref_t space_ref, uint8_t num_segments,
    vef_storage_trx_ref_t trx_ref, vef_storage_page_num_t *root_page_num_p,
    char *error_msg, uint32_t error_msg_len) {
  if (root_page_num_p == nullptr || num_segments == 0) {
    if (error_msg != nullptr && error_msg_len > 0) {
      snprintf(error_msg, error_msg_len, "Invalid argument: %s",
               root_page_num_p == nullptr ? "root_page_num_p is null"
                                          : "num_segments is 0");
    }
    return VEF_STORAGE_ERROR_INVALID_ARGUMENT;
  }
  *root_page_num_p = VEF_STORAGE_PAGE_NUM_INVALID;
  uint8_t num_allocated = 0;

  // Create first segment
  log_free_check();

  mtr_t mtr;
  vef_segment_mtr_start(&mtr, space_ref);

  // First segment: allocate root page
  uint16_t seg_offset = vef_segment_header_offset(0);
  buf_block_t *block = fseg_create(space_ref, 0, seg_offset, &mtr);

  if (block == nullptr) {
    ib::warn(ER_VILLAGESQL_GENERIC_MESSAGE)
        << "InnoDB: First Segment allocation failed.";
    mtr.commit();
    if (error_msg != nullptr && error_msg_len > 0) {
      snprintf(error_msg, error_msg_len, "First segment allocation failed");
    }
    return VEF_STORAGE_ERROR_OUT_OF_SPACE;
  }

  vef_storage_page_num_t root_page_num = block->get_page_no();
  *root_page_num_p = root_page_num;

  // Keep the segment header fseg_create wrote at seg_offset.
  zero_if_temporary(block, FIL_PAGE_DATA, seg_offset);
  zero_if_temporary(block, seg_offset + FSEG_HEADER_SIZE,
                    UNIV_PAGE_SIZE - FIL_PAGE_DATA_END);

  unsigned char *page_data = buf_block_get_frame(block);

  // Zero the headers of the segments yet to be created.
  if (num_segments > 1) {
    mlog_write_string(page_data + vef_segment_header_offset(1), kZeroHeaders,
                      (num_segments - 1) * VEF_STORAGE_SEGMENT_HEADER_SIZE,
                      &mtr);
  }

  // Write the marker and the number of segments.
  const page_size_t page_size(UNIV_PAGE_SIZE, UNIV_PAGE_SIZE, false);
  fseg_inode_t *inode = fseg_inode_get(page_data + seg_offset, space_ref,
                                       page_size, &mtr, nullptr);
  const uint64_t marker = mach_read_from_8(inode + FSEG_ID);
  mlog_write_ull(page_data + vef_segment_marker_offset(num_segments), marker,
                 &mtr);
  mlog_write_ulint(page_data + VEF_STORAGE_PAGE_HEADER_SIZE, num_segments,
                   MLOG_1BYTE, &mtr);
  num_allocated = 1;
  mtr.commit();

  // Log the segments so that they are freed if the transaction rolls back or
  // the server crashes before it commits.
  bool logged = false;
  trx_t *trx = vef_ddl_trx(trx_ref);
  if (trx != nullptr && log_ddl != nullptr) {
    dberr_t derr = log_ddl->write_free_segments_log(
        trx, space_ref, root_page_num, marker, false, &logged);
    if (derr != DB_SUCCESS) {
      (void)villagesql::innodb::segment_free(space_ref, root_page_num, marker);
      if (error_msg != nullptr && error_msg_len > 0) {
        snprintf(error_msg, error_msg_len, "Failed to write DDL log");
      }
      return VEF_STORAGE_ERROR_GENERAL;
    }
  }

  // Create remaining segments
  while (num_allocated < num_segments) {
    log_free_check();
    vef_segment_mtr_start(&mtr, space_ref);

    seg_offset = vef_segment_header_offset(num_allocated);

    block = fseg_create(space_ref, root_page_num, seg_offset, &mtr);

    if (block == nullptr) {
      ib::warn(ER_VILLAGESQL_GENERIC_MESSAGE)
          << "InnoDB: Segment allocation failed after allocating "
          << num_allocated << " of " << num_segments << " segments.";
      mtr.commit();
      if (error_msg != nullptr && error_msg_len > 0) {
        snprintf(error_msg, error_msg_len,
                 "Segment allocation failed after %u of %u segments",
                 num_allocated, num_segments);
      }
      // Without a DDL log, for example in a temporary tablespace, clean up
      // here.
      if (!logged) {
        (void)villagesql::innodb::segment_free(space_ref, root_page_num,
                                               marker);
      }
      return VEF_STORAGE_ERROR_OUT_OF_SPACE;
    }
    num_allocated++;
    mtr.commit();
  }
  return VEF_STORAGE_SUCCESS;
}

// Free all pages of one segment, reloading the root page between mtr restarts,
// then free the segment header. Leaves mtr active on return.
static int vef_drop_one_segment(vef_storage_space_ref_t space_ref,
                                vef_storage_page_num_t root_page_num,
                                uint8_t seg_no, buf_block_t **root_block_p,
                                mtr_t *mtr) {
  uint16_t seg_offset = vef_segment_header_offset(seg_no);

  unsigned char *page_data = buf_block_get_frame(*root_block_p);
  unsigned char *seg_header = page_data + seg_offset;

  // Segment was never created.
  if (mach_read_from_4(seg_header + FSEG_HDR_PAGE_NO) == 0) {
    return VEF_STORAGE_SUCCESS;
  }

  auto free_step = [&]() {
    // Free all pages except the segment header for first segment holding the
    // root page.
    return (seg_no == 0) ? fseg_free_step_not_header(seg_header, false, mtr)
                         : fseg_free_step(seg_header, false, mtr);
  };

  while (!free_step()) {
    // Commit and restart mtr between steps, reloading the root page each time.
    mtr->commit();
    log_free_check();
    vef_segment_mtr_start(mtr, space_ref);

    page_size_t page_size(UNIV_PAGE_SIZE, UNIV_PAGE_SIZE, false);
    page_id_t page_id(space_ref, root_page_num);
    *root_block_p =
        buf_page_get(page_id, page_size, RW_X_LATCH, UT_LOCATION_HERE, mtr);

    if (*root_block_p == nullptr) {
      return VEF_STORAGE_ERROR_PAGE_LOAD;
    }

    // Re-get header pointer after reloading the page
    page_data = buf_block_get_frame(*root_block_p);
    seg_header = page_data + seg_offset;
  }

  // Free the segment header
  if (seg_no == 0)
    while (!fseg_free_step(seg_header, false, mtr));

  return VEF_STORAGE_SUCCESS;
}

extern "C" int vef_storage_segment_drop(vef_storage_space_ref_t space_ref,
                                        vef_storage_trx_ref_t trx_ref,
                                        vef_storage_page_num_t root_page_num,
                                        char *error_msg,
                                        uint32_t error_msg_len) {
  // Read the marker identifying the segments.
  mtr_t mtr;
  start_mtr(space_ref, &mtr);

  page_size_t page_size(UNIV_PAGE_SIZE, UNIV_PAGE_SIZE, false);
  page_id_t page_id(space_ref, root_page_num);

  buf_block_t *block =
      buf_page_get(page_id, page_size, RW_S_LATCH, UT_LOCATION_HERE, &mtr);

  if (block == nullptr) {
    ib::warn(ER_VILLAGESQL_GENERIC_MESSAGE)
        << "InnoDB: Segment drop failed while loading root page with page ID: "
        << page_id;
    mtr.commit();
    if (error_msg != nullptr && error_msg_len > 0) {
      snprintf(error_msg, error_msg_len,
               "Segment drop failed to load root page %u in space %u",
               root_page_num, space_ref);
    }
    return VEF_STORAGE_ERROR_PAGE_LOAD;
  }

  const unsigned char *page_data = buf_block_get_frame(block);
  const uint8_t num_segments =
      mach_read_from_1(page_data + VEF_STORAGE_PAGE_HEADER_SIZE);
  const uint64_t marker =
      mach_read_from_2(page_data + FIL_PAGE_TYPE) != FIL_PAGE_TYPE_SYS ||
              num_segments == 0
          ? 0
          : mach_read_from_8(page_data +
                             vef_segment_marker_offset(num_segments));
  mtr.commit();

  // Not a segment root or already dropped.
  if (marker == 0) {
    return VEF_STORAGE_SUCCESS;
  }

  // Defer the drop until the transaction commits.
  trx_t *trx = vef_ddl_trx(trx_ref);

  // Dropping a table in its own tablespace removes the tablespace, so there is
  // no need to free the segments. If the drop is rolled back, nothing changed.
  if (trx != nullptr && trx_get_dict_operation(trx) == TRX_DICT_OP_TABLE &&
      fsp_is_file_per_table(space_ref, fil_space_get_flags(space_ref))) {
    return VEF_STORAGE_SUCCESS;
  }

  if (trx != nullptr && log_ddl != nullptr) {
    bool logged = false;
    dberr_t derr = log_ddl->write_free_segments_log(
        trx, space_ref, root_page_num, marker, true, &logged);
    if (derr != DB_SUCCESS) {
      if (error_msg != nullptr && error_msg_len > 0) {
        snprintf(error_msg, error_msg_len, "Failed to write DDL log");
      }
      return VEF_STORAGE_ERROR_GENERAL;
    }
    if (logged) {
      return VEF_STORAGE_SUCCESS;
    }
  }

  // Not DDL logged, for example a temporary tablespace: free immediately.
  int err = villagesql::innodb::segment_free(space_ref, root_page_num, marker);
  if (err != VEF_STORAGE_SUCCESS && error_msg != nullptr && error_msg_len > 0) {
    snprintf(error_msg, error_msg_len,
             "Segment drop failed for root page %u in space %u", root_page_num,
             space_ref);
  }
  return err;
}

// Page Interface Implementation

extern "C" int vef_storage_page_load(
    vef_storage_block_ref_t *block_p, uint64_t *position_p,
    unsigned char **data_p, uint32_t *data_size_p,
    vef_storage_space_ref_t space_ref, vef_storage_page_num_t page_num,
    vef_storage_latch_t latch_mode, vef_storage_mtr_ref_t mtr_ref,
    char *error_msg, uint32_t error_msg_len) {
  if (block_p == nullptr || position_p == nullptr || data_p == nullptr ||
      data_size_p == nullptr || mtr_ref == nullptr) {
    if (error_msg != nullptr && error_msg_len > 0) {
      snprintf(error_msg, error_msg_len, "Invalid argument: null pointer");
    }
    return VEF_STORAGE_ERROR_INVALID_ARGUMENT;
  }

  mtr_t *mtr = static_cast<mtr_t *>(mtr_ref);

  page_size_t page_size(UNIV_PAGE_SIZE, UNIV_PAGE_SIZE, false);
  page_id_t page_id(space_ref, page_num);

  disable_redo_if_temporary(space_ref, mtr);

  ulint innodb_latch = abi_to_innodb_latch(latch_mode);
  ulint savepoint = mtr->get_savepoint();

  buf_block_t *buf_block =
      buf_page_get(page_id, page_size, innodb_latch, UT_LOCATION_HERE, mtr);

  if (buf_block == nullptr) {
    ib::warn(ER_VILLAGESQL_GENERIC_MESSAGE)
        << "InnoDB: Failed to load page for page ID: " << page_id;
    if (error_msg != nullptr && error_msg_len > 0) {
      snprintf(error_msg, error_msg_len, "Failed to load page %u in space %u",
               page_num, space_ref);
    }
    return VEF_STORAGE_ERROR_PAGE_LOAD;
  }

  *block_p = static_cast<vef_storage_block_ref_t>(buf_block);
  *position_p = static_cast<uint64_t>(savepoint);
  *data_p = buf_block_get_frame(buf_block);
  *data_size_p = UNIV_PAGE_SIZE;

  return VEF_STORAGE_SUCCESS;
}

extern "C" int vef_storage_page_allocate_and_load(
    vef_storage_block_ref_t *block_p, vef_storage_page_num_t *page_num_p,
    unsigned char **data_p, uint32_t *data_size_p,
    unsigned char *segment_header, vef_storage_mtr_ref_t mtr_ref,
    char *error_msg, uint32_t error_msg_len) {
  if (block_p == nullptr || page_num_p == nullptr || data_p == nullptr ||
      data_size_p == nullptr || segment_header == nullptr ||
      mtr_ref == nullptr) {
    if (error_msg != nullptr && error_msg_len > 0) {
      snprintf(error_msg, error_msg_len, "Invalid argument: null pointer");
    }
    return VEF_STORAGE_ERROR_INVALID_ARGUMENT;
  }

  mtr_t *mtr = static_cast<mtr_t *>(mtr_ref);

  // Allocate in a separate redo-logged mtr, latching/initializing the page in
  // the caller's content mtr, so allocation is crash-recoverable even when the
  // contents are written no-redo. Mirrors Page_load::init in btr0load.cc.
  mtr_t alloc_mtr;
  start_mtr(page_get_space_id(page_align(segment_header)), &alloc_mtr);
  buf_block_t *buf_block = fseg_alloc_free_page_general(
      segment_header, 0, FSP_NO_DIR, false, &alloc_mtr, mtr);
  alloc_mtr.commit();

  if (buf_block == nullptr) {
    ib::warn(ER_VILLAGESQL_GENERIC_MESSAGE)
        << "InnoDB: Failed to allocate page.";
    if (error_msg != nullptr && error_msg_len > 0) {
      snprintf(error_msg, error_msg_len, "Failed to allocate page");
    }
    return VEF_STORAGE_ERROR_OUT_OF_SPACE;
  }

  zero_if_temporary(buf_block, FIL_PAGE_DATA,
                    UNIV_PAGE_SIZE - FIL_PAGE_DATA_END);

  // Set page type
  unsigned char *page_data = buf_block_get_frame(buf_block);
  mlog_write_ulint(page_data + FIL_PAGE_TYPE, FIL_PAGE_TYPE_BLOB, MLOG_2BYTES,
                   mtr);

  *block_p = static_cast<vef_storage_block_ref_t>(buf_block);
  *page_num_p = buf_block->get_page_no();
  *data_p = page_data;
  *data_size_p = UNIV_PAGE_SIZE;

  return VEF_STORAGE_SUCCESS;
}

extern "C" int vef_storage_page_latch(vef_storage_block_ref_t block,
                                      uint64_t position,
                                      vef_storage_latch_t latch,
                                      vef_storage_mtr_ref_t mtr_ref,
                                      char *error_msg, uint32_t error_msg_len) {
  if (block == nullptr || mtr_ref == nullptr) {
    if (error_msg != nullptr && error_msg_len > 0) {
      snprintf(error_msg, error_msg_len, "Invalid argument: %s is null",
               block == nullptr ? "block" : "mtr_ref");
    }
    return VEF_STORAGE_ERROR_INVALID_ARGUMENT;
  }

  mtr_t *mtr = static_cast<mtr_t *>(mtr_ref);
  buf_block_t *buf_block = static_cast<buf_block_t *>(block);

  ulint savepoint = static_cast<ulint>(position);

  if (latch == VEF_STORAGE_PAGE_LATCH_SHARED_EXCLUSIVE) {
    mtr->sx_latch_at_savepoint(savepoint, buf_block);
  } else if (latch == VEF_STORAGE_PAGE_LATCH_EXCLUSIVE) {
    mtr->x_latch_at_savepoint(savepoint, buf_block);
  }
  return VEF_STORAGE_SUCCESS;
}

extern "C" int vef_storage_page_release(vef_storage_block_ref_t block,
                                        uint64_t position,
                                        vef_storage_mtr_ref_t mtr_ref,
                                        char *error_msg,
                                        uint32_t error_msg_len) {
  if (block == nullptr || mtr_ref == nullptr) {
    if (error_msg != nullptr && error_msg_len > 0) {
      snprintf(error_msg, error_msg_len, "Invalid argument: %s is null",
               block == nullptr ? "block" : "mtr_ref");
    }
    return VEF_STORAGE_ERROR_INVALID_ARGUMENT;
  }

  mtr_t *mtr = static_cast<mtr_t *>(mtr_ref);
  buf_block_t *buf_block = static_cast<buf_block_t *>(block);

  ulint savepoint = static_cast<ulint>(position);
  mtr->release_block_at_savepoint(savepoint, buf_block);

  return VEF_STORAGE_SUCCESS;
}

extern "C" uint32_t vef_storage_page_get_size(
    vef_storage_space_ref_t space_ref) {
  (void)space_ref;  // Currently all pages are same size
  return UNIV_PAGE_SIZE;
}

extern "C" void vef_storage_page_write_integer(
    vef_storage_block_ref_t block, vef_storage_page_offset_t offset,
    uint64_t value, vef_storage_integer_bytes_t bytes,
    vef_storage_mtr_ref_t mtr_ref) {
  if (block == nullptr || mtr_ref == nullptr) {
    return;
  }

  buf_block_t *buf_block = static_cast<buf_block_t *>(block);
  unsigned char *page_data = buf_block_get_frame(buf_block);
  mtr_t *mtr = static_cast<mtr_t *>(mtr_ref);

  unsigned char *loc = page_data + offset;
  auto val = static_cast<ulint>(value);

  switch (bytes) {
    case VEF_STORAGE_PAGE_INT_1BYTE:
      mlog_write_ulint(loc, val, MLOG_1BYTE, mtr);
      break;
    case VEF_STORAGE_PAGE_INT_2BYTES:
      mlog_write_ulint(loc, val, MLOG_2BYTES, mtr);
      break;
    case VEF_STORAGE_PAGE_INT_4BYTES:
      mlog_write_ulint(loc, val, MLOG_4BYTES, mtr);
      break;
    case VEF_STORAGE_PAGE_INT_6BYTES: {
      // Same layout as trx_write_trx_id(). InnoDB has no MLOG_6BYTES record,
      // so log the 6 bytes physically with MLOG_WRITE_STRING.
      ut_ad(value < (uint64_t{1} << 48));
      byte buf[6];
      mach_write_to_6(buf, value);
      mlog_write_string(loc, buf, sizeof(buf), mtr);
      break;
    }
    case VEF_STORAGE_PAGE_INT_8BYTES:
      mlog_write_ull(loc, val, mtr);
      break;
    default:
      ib::warn(ER_VILLAGESQL_GENERIC_MESSAGE)
          << "InnoDB: Invalid integer type to write: " << val;
  }
}

extern "C" void vef_storage_page_write_string(vef_storage_block_ref_t block,
                                              vef_storage_page_offset_t offset,
                                              const unsigned char *str,
                                              uint32_t len,
                                              vef_storage_mtr_ref_t mtr_ref) {
  if (block == nullptr || str == nullptr || mtr_ref == nullptr) {
    return;
  }

  buf_block_t *buf_block = static_cast<buf_block_t *>(block);
  unsigned char *page_data = buf_block_get_frame(buf_block);
  mtr_t *mtr = static_cast<mtr_t *>(mtr_ref);

  unsigned char *loc = page_data + offset;
  mlog_write_string(loc, str, len, mtr);
}

// Force the linker to retain this translation unit so all vef_storage_*
// symbols remain visible in mysqld for extensions loaded at runtime.
using fn_ptr = void (*)();

static fn_ptr vef_storage_symbols[] = {
    (fn_ptr)&vef_storage_mtr_start,
    (fn_ptr)&vef_storage_mtr_commit,
    (fn_ptr)&vef_storage_segment_create,
    (fn_ptr)&vef_storage_segment_drop,
    (fn_ptr)&vef_storage_page_load,
    (fn_ptr)&vef_storage_page_allocate_and_load,
    (fn_ptr)&vef_storage_page_latch,
    (fn_ptr)&vef_storage_page_release,
    (fn_ptr)&vef_storage_page_get_size,
    (fn_ptr)&vef_storage_page_write_integer,
    (fn_ptr)&vef_storage_page_write_string,
};

void vef_storage_api_wrapper_init() { (void)vef_storage_symbols; }

namespace villagesql::innodb {

int segment_free(space_id_t space_id, page_no_t root_page_num,
                 uint64_t marker) {
  log_free_check();

  mtr_t mtr;
  vef_segment_mtr_start(&mtr, space_id);

  page_size_t page_size(UNIV_PAGE_SIZE, UNIV_PAGE_SIZE, false);
  page_id_t page_id(space_id, root_page_num);

  buf_block_t *block =
      buf_page_get(page_id, page_size, RW_X_LATCH, UT_LOCATION_HERE, &mtr);

  if (block == nullptr) {
    ib::warn(ER_VILLAGESQL_GENERIC_MESSAGE)
        << "InnoDB: Segment drop failed while loading root page with page ID: "
        << page_id;
    mtr.commit();
    return VEF_STORAGE_ERROR_PAGE_LOAD;
  }

  unsigned char *page_data = buf_block_get_frame(block);

  // The root page is no longer a segment root if it was freed and reused.
  if (mach_read_from_2(page_data + FIL_PAGE_TYPE) != FIL_PAGE_TYPE_SYS) {
    mtr.commit();
    return VEF_STORAGE_SUCCESS;
  }

  const uint8_t num_segments =
      mach_read_from_1(page_data + VEF_STORAGE_PAGE_HEADER_SIZE);
  const uint16_t marker_offset = vef_segment_marker_offset(num_segments);

  // Already dropped, or the page was reused by another segment root.
  if (num_segments == 0 || marker == 0 ||
      mach_read_from_8(page_data + marker_offset) != marker) {
    mtr.commit();
    return VEF_STORAGE_SUCCESS;
  }

  for (uint8_t seg_no = num_segments; seg_no > 0;) {
    --seg_no;
    int err =
        vef_drop_one_segment(space_id, root_page_num, seg_no, &block, &mtr);

    if (err != VEF_STORAGE_SUCCESS) {
      ib::warn(ER_VILLAGESQL_GENERIC_MESSAGE)
          << "InnoDB: Segment drop failed after dropping "
          << (num_segments - (seg_no + 1)) << " of "
          << static_cast<uint32_t>(num_segments) << " segments.";
      mtr.commit();
      return err;
    }
  }

  // Stamp the marker in the mtr that frees the root page.
  page_data = buf_block_get_frame(block);
  mlog_write_ull(page_data + marker_offset, 0, &mtr);
  mtr.commit();
  return VEF_STORAGE_SUCCESS;
}

}  // namespace villagesql::innodb
