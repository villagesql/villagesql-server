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

// vsql_session_var_lists_test extension: declares session variables in two
// SessionVarCapability instances, so the session_var request slot holds two
// descriptor lists. Each capability reads its own variables, which checks
// that the server registered both lists and tells their reads apart.

#include <string>

#include <villagesql/preview/session_var.h>
#include <villagesql/vsql.h>

using namespace vsql;
namespace sv = vsql::preview_session_var;

static auto FIRST_VARS = sv::make_capability({
    sv::make_int("first_int", "Integer from the first list").default_(1),
});

static auto SECOND_VARS = sv::make_capability({
    sv::make_int("second_int", "Integer from the second list").default_(2),
    sv::make_str("second_str", "String from the second list")
        .default_("second"),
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

void read_second_str_impl(StringResult out) {
  std::string val;
  if (SECOND_VARS.get_session_str("second_str", val)) {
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
                  .build())
        .func(make_func<&read_second_str_impl>("read_second_str")
                  .returns(STRING)
                  .no_params()
                  .build()))
