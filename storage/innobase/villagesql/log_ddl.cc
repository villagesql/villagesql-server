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

#include <current_thd.h>
#include <sql_thd_internal_api.h>

#include "dict0dict.h"
#include "fil0fil.h"
#include "fsp0sysspace.h"
#include "handler/ha_innodb.h"
#include "log0ddl.h"
#include "mysql/plugin.h"
#include "srv0srv.h"
#include "trx0trx.h"
#include "ut0dbg.h"

#include "villagesql/log_ddl.h"

static std::ostream &operator<<(std::ostream &o, const DDL_Record &record) {
  return record.print(o);
}

/** Crash injection counter used before writing FREE SEGMENTS log */
static uint32_t crash_before_free_segments_log_counter = 1;

/** Crash injection counter used after writing FREE SEGMENTS log */
static uint32_t crash_after_free_segments_log_counter = 1;

/** Crash injection counter used after deleting FREE SEGMENTS log */
static uint32_t crash_after_free_segments_delete_counter = 1;

static uint32_t crash_after_free_segments_replay_counter = 1;

namespace villagesql::innodb {

void free_segments_crash_reset() {
  crash_before_free_segments_log_counter = 1;
  crash_after_free_segments_log_counter = 1;
  crash_after_free_segments_delete_counter = 1;
  crash_after_free_segments_replay_counter = 1;
}

}  // namespace villagesql::innodb

dberr_t Log_DDL::write_free_segments_log(trx_t *trx, space_id_t space_id,
                                         page_no_t root_page_no,
                                         uint64_t marker, bool is_drop,
                                         bool *logged) {
  ut_ad(trx == thd_to_trx(current_thd));

  *logged = false;

  if (skip(nullptr, trx->mysql_thd) || fsp_is_system_temporary(space_id) ||
      fsp_is_session_temporary(space_id)) {
    return (DB_SUCCESS);
  }

  uint64_t id = next_id();
  ulint thread_id = thd_get_thread_id(trx->mysql_thd);
  dberr_t err;

  trx->ddl_operation = true;

  DBUG_INJECT_CRASH("ddl_log_crash_before_free_segments_log",
                    crash_before_free_segments_log_counter++);

  if (is_drop) {
    /* Drop case, if committed, will be redo only */
    err = insert_free_segments_log(trx, id, thread_id, space_id, root_page_no,
                                   marker);
    if (err != DB_SUCCESS) {
      return err;
    }

    DBUG_INJECT_CRASH("ddl_log_crash_after_free_segments_log",
                      crash_after_free_segments_log_counter++);
  } else {
    /* The segments will be freed if the creating trx is rolled back */
    err = insert_free_segments_log(nullptr, id, thread_id, space_id,
                                   root_page_no, marker);
    if (err != DB_SUCCESS) {
      return err;
    }

    DBUG_INJECT_CRASH("ddl_log_crash_after_free_segments_log",
                      crash_after_free_segments_log_counter++);

    /* Delete this operation if the create trx is committed */
    err = delete_by_id(trx, id, false);
    ut_ad(err == DB_SUCCESS || err == DB_TOO_MANY_CONCURRENT_TRXS);

    DBUG_INJECT_CRASH("ddl_log_crash_after_free_segments_delete",
                      crash_after_free_segments_delete_counter++);
  }

  *logged = (err == DB_SUCCESS);
  return (err);
}

dberr_t Log_DDL::insert_free_segments_log(trx_t *trx, uint64_t id,
                                          ulint thread_id, space_id_t space_id,
                                          page_no_t root_page_no,
                                          uint64_t marker) {
  dberr_t error;
  bool has_dd_trx = (trx != nullptr);
  if (!has_dd_trx) {
    trx = trx_allocate_for_background();
    trx_start_internal(trx, UT_LOCATION_HERE);
    trx->ddl_operation = true;
  } else {
    trx_start_if_not_started(trx, true, UT_LOCATION_HERE);
  }

  ut_ad(trx->ddl_operation);

  DDL_Record record;
  record.set_id(id);
  record.set_thread_id(thread_id);
  record.set_type(Log_Type::FREE_SEGMENTS_LOG);
  record.set_space_id(space_id);
  record.set_page_no(root_page_no);
  record.set_index_id(marker);

  {
    DDL_Log_Table ddl_log(trx);
    error = ddl_log.insert(record);
  }

  if (!has_dd_trx) {
    trx_commit_for_mysql(trx);
    trx_free_for_background(trx);
  }

  if (error == DB_SUCCESS && srv_print_ddl_logs) {
    ib::info(ER_IB_MSG_647) << "DDL log insert : " << record;
  }

  return (error);
}

void Log_DDL::replay_free_segments_log(space_id_t space_id,
                                       page_no_t root_page_no,
                                       uint64_t marker) {
  ut_ad(space_id != SPACE_UNKNOWN);
  ut_ad(root_page_no != FIL_NULL);

  /* Skip if it is a single table tablespace and the .ibd file is missing */
  if (fil_space_get_flags(space_id) == UINT32_UNDEFINED) {
    if (srv_print_ddl_logs) {
      ib::info(ER_IB_MSG_655)
          << "DDL log replay : FREE tablespace " << space_id << " is missing.";
    }

    return;
  }

  (void)villagesql::innodb::segment_free(space_id, root_page_no, marker);

  DBUG_INJECT_CRASH("ddl_log_crash_after_free_segments_replay",
                    crash_after_free_segments_replay_counter++);
}
