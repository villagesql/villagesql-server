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

// vsql_session_var_dup_test extension: declares the same session variable in
// two SessionVarCapability instances. Registering the second list fails, so
// INSTALL fails, and the server must unregister the first list's variables.

#include <villagesql/preview/session_var.h>
#include <villagesql/vsql.h>

using namespace vsql;
namespace sv = vsql::preview_session_var;

static auto FIRST_VARS = sv::make_capability({
    sv::make_int("kept_int", "Registered from the first list").default_(1),
    sv::make_int("dup_int", "Declared in both lists").default_(1),
});

static auto SECOND_VARS = sv::make_capability({
    sv::make_int("dup_int", "Declared in both lists").default_(2),
});

void noop_impl(IntResult out) { out.set(0); }

VEF_GENERATE_ENTRY_POINTS(
    make_extension()
        .with(FIRST_VARS)
        .with(SECOND_VARS)
        .func(make_func<&noop_impl>("noop").returns(INT).no_params().build()))
