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

// vsql_session_var_v5_lists_test extension: declares session variables in two
// SessionVarCapability instances, built against the frozen stable_sdk/v5
// snapshot. Each instance is a separate registry capability, so the server
// populates session_var once for each list. Each capability reads its own
// variable, which checks that both lists stay registered.

#include <villagesql/preview/session_var.h>
#include <villagesql/vsql.h>

using namespace vsql;
namespace sv = vsql::preview_session_var;

static auto FIRST_VARS = sv::make_capability({
    sv::make_int("first_int", "Integer from the first list").default_(1),
});

static auto SECOND_VARS = sv::make_capability({
    sv::make_int("second_int", "Integer from the second list").default_(2),
});

static auto FIRST_INT = FIRST_VARS.int_var("first_int");
static auto SECOND_INT = SECOND_VARS.int_var("second_int");

void read_first_int_impl(IntResult out) {
  long long val = 0;
  if (FIRST_INT.read(val)) {
    out.set_null();
    return;
  }
  out.set(val);
}

void read_second_int_impl(IntResult out) {
  long long val = 0;
  if (SECOND_INT.read(val)) {
    out.set_null();
    return;
  }
  out.set(val);
}

VEF_GENERATE_ENTRY_POINTS(
    make_extension()
        .with(FIRST_VARS)
        .with(SECOND_VARS)
        .func(make_func<&read_first_int_impl>("read_first_int")
                  .returns(INT)
                  .no_params()
                  .build())
        .func(make_func<&read_second_int_impl>("read_second_int")
                  .returns(INT)
                  .no_params()
                  .build()))
