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

#ifndef STORAGE_INNOBASE_VILLAGESQL_LOG_DDL_H_
#define STORAGE_INNOBASE_VILLAGESQL_LOG_DDL_H_

#include <cstdint>

#include "fil0types.h"
#include "fsp0types.h"
#include "univ.i"

namespace villagesql::innodb {

// Frees all segments of an extension storage root page. Does nothing if the
// page is no longer the segment root identified by marker, which is the
// FSEG_ID of its first segment, for example when the segments were already
// freed and the page was reused.
// @param space_id - Tablespace id
// @param root_page_num - Root page number
// @param marker - Marker of the segments to free
// @return VEF_STORAGE_SUCCESS on success, error code on failure
int segment_free(space_id_t space_id, page_no_t root_page_num, uint64_t marker);

// Resets the crash injection counters of the free segments DDL log.
void free_segments_crash_reset();

}  // namespace villagesql::innodb

#endif  // STORAGE_INNOBASE_VILLAGESQL_LOG_DDL_H_
