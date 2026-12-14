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

// An encoder that reports a requested length without writing past its buffer.
#include <villagesql/vsql.h>

#include <cstring>
#include <map>
#include <string>
#include <string_view>

void encode_length(std::string_view input, vsql::CustomResult out) {
  auto buffer = out.buffer();
  memset(buffer.data(), 'x', buffer.size());
  out.set_length(input.empty() ? buffer.size()
                               : static_cast<size_t>(input.front() - '0'));
}

void encode_binary_length(vsql::Span<const unsigned char> input,
                          vsql::CustomResult out) {
  encode_length(std::string_view(reinterpret_cast<const char *>(input.data()),
                                 input.size()),
                out);
}

void decode_length(vsql::CustomArg input, vsql::StringResult out) {
  out.set(std::to_string(input.value().size()));
}

int compare_length(vsql::CustomArg a, vsql::CustomArg b) {
  return (a.value().size() > b.value().size()) -
         (a.value().size() < b.value().size());
}

struct LengthParams {
  int length;
  static LengthParams parse(const std::map<std::string, std::string> &params) {
    return {std::stoi(params.at("length"))};
  }
  static void to_strings(const LengthParams &params,
                         std::map<std::string, std::string> &out) {
    out["length"] = std::to_string(params.length);
  }
};

bool int_to_params(int64_t length, std::map<std::string, std::string> &params,
                   char *) {
  params["length"] = std::to_string(length);
  return false;
}

bool resolve_params(const std::map<std::string, std::string> &params,
                    vsql::ResolvedTypeParams *result, char *) {
  result->persisted_length = std::stoi(params.at("length"));
  result->max_decode_buffer_length = 16;
  return false;
}

void encode_param_length(vsql::MaybeParams<LengthParams> &,
                         std::string_view input, vsql::CustomResult out) {
  encode_length(input, out);
}

void decode_param_length(vsql::CustomArgWith<LengthParams> input,
                         vsql::StringResult out) {
  out.set(std::to_string(input.value().size()));
}

int compare_param_length(vsql::CustomArgWith<LengthParams>,
                         vsql::CustomArgWith<LengthParams>) {
  return 0;
}

constexpr char kFixed[] = "FIXED";
constexpr char kVariable[] = "VARIABLE";
constexpr char kParam[] = "PARAM";
constexpr auto FIXED = vsql::make_type<kFixed>()
                           .persisted_length(8)
                           .max_decode_buffer_length(16)
                           .from_string<&encode_length>()
                           .from_binary<&encode_binary_length>()
                           .to_string<&decode_length>()
                           .compare<&compare_length>()
                           .build();
constexpr auto VARIABLE = vsql::make_type<kVariable>()
                              .variable_length_type()
                              .max_persisted_length(8)
                              .max_decode_buffer_length(16)
                              .from_string<&encode_length>()
                              .from_binary<&encode_binary_length>()
                              .to_string<&decode_length>()
                              .compare<&compare_length>()
                              .build();
constexpr auto PARAM =
    vsql::make_type<kParam>()
        .persisted_length(-1)
        .max_persisted_length(8)
        .max_decode_buffer_length(16)
        .params<LengthParams, &LengthParams::parse, &LengthParams::to_strings>()
        .int_to_params<&int_to_params>()
        .resolve_params<&resolve_params>()
        .from_string<&encode_param_length>()
        .to_string<&decode_param_length>()
        .compare<&compare_param_length>()
        .build();

VEF_GENERATE_ENTRY_POINTS(
    make_extension().type(FIXED).type(VARIABLE).type(PARAM))
