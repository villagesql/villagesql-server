// Copyright (c) 2026 VillageSQL Contributors
//
// This program is free software; you can redistribute it and/or modify
// it under the terms of the GNU General Public License, version 2.0,
// as published by the Free Software Foundation.
//
// This program is designed to work with certain software (including
// but not limited to OpenSSL) that is licensed under separate terms,
// as designated in a particular file or component or in included license
// documentation.  The authors of MySQL hereby grant you an additional
// permission to link the program and your derivative works with the
// separately licensed software that they have either included with
// the program or referenced in the documentation.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License, version 2.0, for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program; if not, write to the Free Software
// Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA

// Built against stable_sdk/v5. throwing_sum's aggregate state throws from its
// destructor, so the SDK-generated postrun that deletes it reports
// VEF_RESULT_ERROR.

#include <villagesql/vsql.h>

#include <stdexcept>

using namespace vsql;

struct ThrowingState {
  long long sum = 0;

  ~ThrowingState() noexcept(false) {
    throw std::runtime_error("state destructor threw");
  }

  static void clear(ThrowingState &s) { s.sum = 0; }
  static void acc(ThrowingState &s, IntArg v) {
    if (!v.is_null()) s.sum += v.value();
  }
  static void result(const ThrowingState &s, IntResult out) { out.set(s.sum); }
};

VEF_GENERATE_ENTRY_POINTS(make_extension().func(
    make_aggregate_func<ThrowingState, &ThrowingState::result>("throwing_sum")
        .returns(INT)
        .param(INT)
        .clear<&ThrowingState::clear>()
        .accumulate<&ThrowingState::acc>()
        .build()))
