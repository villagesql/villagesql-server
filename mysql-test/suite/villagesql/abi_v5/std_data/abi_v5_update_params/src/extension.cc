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

// update_protocol_test 1.0.0: PTYPE as update_params_test_1_0.cc defines it,
// written against the stable v5 SDK. resolve_params reads only 'len', so other
// parameters such as 'label' are accepted and stored.

#include <villagesql/vsql.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <string>
#include <string_view>

constexpr int64_t kPtypeMaxPersisted = 64;

struct PtypeParams {
  int64_t len = 0;

  static PtypeParams parse(const std::map<std::string, std::string> &params) {
    PtypeParams p;
    auto it = params.find("len");
    if (it != params.end()) p.len = strtoll(it->second.c_str(), nullptr, 10);
    return p;
  }

  static void to_strings(const PtypeParams &p,
                         std::map<std::string, std::string> &out) {
    out["len"] = std::to_string(p.len);
  }
};

bool ptype_resolve_params(const std::map<std::string, std::string> &params,
                          vsql::ResolvedTypeParams *result, char *error_msg) {
  auto it = params.find("len");
  if (it == params.end()) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN, "PTYPE requires a 'len' parameter");
    return true;
  }
  int64_t len = strtoll(it->second.c_str(), nullptr, 10);
  if (len <= 0 || len > kPtypeMaxPersisted) {
    snprintf(error_msg, VEF_MAX_ERROR_LEN,
             "PTYPE 'len' must be a positive integer <= %lld",
             static_cast<long long>(kPtypeMaxPersisted));
    return true;
  }
  result->persisted_length = len;
  result->max_decode_buffer_length = kPtypeMaxPersisted;
  return false;
}

// Stores the text's bytes, zero-padded to the column's width, and reads them
// back up to the first zero byte.
void ptype_from_string(vsql::MaybeParams<PtypeParams> &, std::string_view from,
                       vsql::CustomResult out) {
  auto buf = out.buffer();
  memset(buf.data(), 0, buf.size());
  size_t n = from.size() < buf.size() ? from.size() : buf.size();
  memcpy(buf.data(), from.data(), n);
  out.set_length(buf.size());
}

void ptype_to_string(vsql::CustomArgWith<PtypeParams> in,
                     vsql::StringResult out) {
  if (in.is_null()) {
    out.set_length(0);
    return;
  }
  auto data = in.value();
  size_t n = strnlen(reinterpret_cast<const char *>(data.data()), data.size());
  out.set(std::string_view(reinterpret_cast<const char *>(data.data()), n));
}

int ptype_compare(vsql::CustomArgWith<PtypeParams> a,
                  vsql::CustomArgWith<PtypeParams> b) {
  auto va = a.value();
  auto vb = b.value();
  size_t n = va.size() < vb.size() ? va.size() : vb.size();
  int c = memcmp(va.data(), vb.data(), n);
  if (c != 0) return c;
  return (va.size() > vb.size()) - (va.size() < vb.size());
}

static constexpr const char kPtypeName[] = "PTYPE";

constexpr auto PTYPE =
    vsql::make_type<kPtypeName>()
        .persisted_length(-1)
        .max_persisted_length(kPtypeMaxPersisted)
        .max_decode_buffer_length(kPtypeMaxPersisted)
        .params<PtypeParams, &PtypeParams::parse, &PtypeParams::to_strings>()
        .resolve_params<&ptype_resolve_params>()
        .from_string<&ptype_from_string>()
        .to_string<&ptype_to_string>()
        .compare<&ptype_compare>()
        .build();

using namespace vsql;

VEF_GENERATE_ENTRY_POINTS(make_extension().type(PTYPE))
