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

// Test only extension for errors reported by postrun. Each function returns
// its argument. postrun_error_probe's postrun reports an error through
// PostrunResult, postrun_throw_probe's postrun throws, and prerun_throw_probe's
// prerun throws. The functions are deterministic only so they are allowed in a
// generated column. Each reported error is numbered, so that no two error log
// lines are the same: mtr folds identical consecutive lines into one, which
// assert_error_log.inc cannot match.

#include <villagesql/vsql.h>

#include <atomic>
#include <stdexcept>
#include <string>

using namespace vsql;

void noop_prerun(PrerunArgs, PrerunResult) {}

void identity(IntArg x, IntResult out) {
  if (x.is_null()) {
    out.set_null();
    return;
  }
  out.set(x.value());
}

static std::atomic<long long> g_error_count{0};

void error_postrun(PostrunArgs, PostrunResult out) {
  out.error("forced postrun error " + std::to_string(++g_error_count));
}

void throw_postrun(PostrunArgs) { throw std::runtime_error("postrun threw"); }

void throw_prerun(PrerunArgs, PrerunResult) {
  throw std::runtime_error("prerun threw");
}

VEF_GENERATE_ENTRY_POINTS(make_extension()
                              .func(make_func<&identity>("postrun_error_probe")
                                        .returns(INT)
                                        .param(INT)
                                        .deterministic()
                                        .prerun<&noop_prerun>()
                                        .postrun<&error_postrun>()
                                        .build())
                              .func(make_func<&identity>("postrun_throw_probe")
                                        .returns(INT)
                                        .param(INT)
                                        .deterministic()
                                        .prerun<&noop_prerun>()
                                        .postrun<&throw_postrun>()
                                        .build())
                              .func(make_func<&identity>("prerun_throw_probe")
                                        .returns(INT)
                                        .param(INT)
                                        .deterministic()
                                        .prerun<&throw_prerun>()
                                        .build()))
