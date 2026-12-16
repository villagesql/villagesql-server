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

#include "villagesql/schema/descriptor/type_context.h"

#include <algorithm>
#include <cassert>
#include <cerrno>
#include <cstdlib>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "mysql/strings/m_ctype.h"
#include "sql/strfunc.h"
#include "template_utils.h"
#include "villagesql/include/bounded_message.h"
#include "villagesql/include/error.h"
#include "villagesql/schema/identifier_names.h"
#include "villagesql/schema/systable/helpers.h"
#include "villagesql/types/special_vdf_call.h"

namespace villagesql {

namespace {

// The most distinct parameter strings that get a token. Later ones get 0,
// which the ABI defines as "no token", so that the table below cannot grow
// without bound in a server that keeps seeing new parameters (for example
// CAST to a type with a different length each time). An extension still
// finds those by their strings.
constexpr size_t kMaxTypeParamTokens = 65536;

// Returns the token of a canonical parameter string: its 1-based position
// among the distinct strings seen by this process. Entries are never removed,
// because the ABI promises that a token keeps its meaning until shutdown.
unsigned int InternTypeParamsToken(const std::string &canonical) {
  static std::mutex mu;
  static std::unordered_map<std::string, unsigned int> tokens;
  std::lock_guard<std::mutex> lock(mu);
  const auto it = tokens.find(canonical);
  if (it != tokens.end()) return it->second;
  if (tokens.size() >= kMaxTypeParamTokens) return 0;
  const unsigned int token = static_cast<unsigned int>(tokens.size()) + 1;
  tokens.emplace(canonical, token);
  return token;
}

}  // namespace

void TypeParameters::assign_abi_token() {
  if (abi_token_ != 0 || str_.empty() || has_error()) return;
  abi_token_ = InternTypeParamsToken(str_);
}

TypeContext::TypeContext(const TypeContextKey &key,
                         const TypeDescriptor *descriptor)
    : descriptor_(descriptor), key_(key) {
  assert(descriptor);
  assert(descriptor->key() == key.descriptor_key());

  // Every VDF call made for this type passes the token, so get it once here.
  key_.assign_parameters_abi_token();

  // Build bound Ops from the descriptor's TypeFunctions + our parameters.
  // Functions may be absent for key-only descriptors (used in tests).
  if (descriptor_->has_encode_fn())
    encode_op_.emplace(descriptor_->encode_fn(), key_.parameters());
  if (descriptor_->has_decode_fn())
    decode_op_.emplace(descriptor_->decode_fn(), key_.parameters());
  if (descriptor_->has_compare_fn())
    compare_op_.emplace(descriptor_->compare_fn(), key_.parameters());
  if (descriptor_->hash_fn().has_value())
    hash_op_.emplace(*descriptor_->hash_fn(), key_.parameters());
  if (descriptor_->from_binary_fn().has_value())
    from_binary_op_.emplace(*descriptor_->from_binary_fn(), key_.parameters());
  if (descriptor_->to_binary_fn().has_value())
    to_binary_op_.emplace(*descriptor_->to_binary_fn(), key_.parameters());

  resolve_cached_values();
}

bool TypeContext::init_intrinsic_default(std::string &error_out) {
  error_out.clear();

  // Protocol-1 types do not define intrinsic defaults; MySQL's built-in default
  // handling is used instead. Nothing to initialize.
  if (descriptor_->protocol() < VEF_PROTOCOL_3) return false;

  // Pre-encode the intrinsic default value. Returns false (success) when a
  // default is stored or when none is needed. Returns true (failure) when the
  // type cannot produce its required default; this is fatal for both
  // fixed-length and variable-length types.
  //
  // Sources tried in order:
  // 1. intrinsic_default_fn VDF: returns a string, which the server converts.
  // 2. intrinsic_default_str: encode the extension-supplied string literal.
  // 3. encode(""): encode the empty string.
  //
  // Parameterized types declared without parameters (is_unknown) cannot encode
  // a default yet: both the storage size and the encode behavior depend on the
  // parameters supplied at column-definition time. Skip them.
  if (is_unknown()) return false;

  // Buffer capacity to encode the default into. Fixed-length and
  // parameter-resolved types have an exact persisted_length and must encode to
  // exactly that many bytes. Variable-length types have no fixed size: encode
  // into the field's max capacity (max_persisted_length) and accept whatever
  // non-empty length the encoder produces (e.g. an empty bitmap/array).
  const bool variable_length = is_variable_length();
  const int64_t capacity =
      variable_length ? field_buffer_length() : persisted_length_;

  // No known storage size (e.g. a fixed-length type whose parameter resolution
  // failed). Nothing to encode a default against.
  if (capacity <= 0) return false;

  const size_t storage_size = static_cast<size_t>(capacity);
  std::vector<unsigned char> buffer(storage_size);
  size_t encoded_length = 0;

  // A fixed-length encode must produce exactly storage_size bytes. A
  // variable-length encode may produce anything in 1..storage_size.
  const auto length_ok = [&](size_t len) {
    return variable_length ? (len > 0 && len <= storage_size)
                           : (len == storage_size);
  };
  const std::string size_expectation =
      variable_length
          ? "expected 1.." + std::to_string(storage_size) + " bytes"
          : "expected persisted_length=" + std::to_string(storage_size);

  // Sources 1, 2, and 3 all produce a string that is then converted.
  // Source 1 calls the intrinsic_default VDF to get the string.
  // Source 2 uses the extension-supplied literal.
  // Source 3 falls back to the empty string.
  std::string input_str;
  if (descriptor_->intrinsic_default_fn().has_value()) {
    const vef_type_params_t tp = parameters().abi_params();
    char error_msg[VEF_MAX_ERROR_LEN] = {};
    if (descriptor_->intrinsic_default_fn()->invoke(tp, &input_str,
                                                    error_msg)) {
      error_out =
          std::string("intrinsic_default function failed: ") + error_msg;
      return true;
    }
  } else if (descriptor_->intrinsic_default_str().has_value()) {
    input_str = *descriptor_->intrinsic_default_str();
  }

  // The input comes from the extension and can be any length. The errors
  // below show only its start, so the expected length that follows it still
  // fits in the error message.
  const auto shown_input = [&input_str] {
    constexpr size_t kMaxInputShownBytes = 64;
    return truncate_for_message(input_str, kMaxInputShownBytes);
  };

  if (!encode_op_.has_value()) {
    error_out = "no encode function available";
    return true;
  }

  // TODO(villagesql-general): consolidate this encode call with TypeEncoder to
  // avoid duplicating the vdf/fn dispatch logic.
  const EncodeOp &op = encode_op_.value();
  if (op.vdf() != nullptr) {
    SpecialVdfCall<CustomResult, StringArg> vdf_call(op.vdf());
    vdf_call.init(TypeParameterSlice(op.parameters().abi_params()),
                  NoInitData{});
    auto r =
        vdf_call.invoke(StringSlice(input_str.c_str(), input_str.size()),
                        pointer_cast<uchar *>(buffer.data()), storage_size);
    if (r && length_ok(*r)) {
      buffer.resize(*r);
      intrinsic_default_buffer_ = std::move(buffer);
      intrinsic_default_size_ = *r;
      return false;
    }
    if (!r) {
      error_out = "from_string VDF failed to encode intrinsic default input '" +
                  shown_input() + "' (" + size_expectation + ")";
    } else {
      error_out = "from_string VDF encoded intrinsic default input '" +
                  shown_input() + "' to " + std::to_string(*r) + " bytes, " +
                  size_expectation;
    }
  } else if (op.fn() != nullptr) {
    bool fn_failed = op.fn()(buffer.data(), storage_size, input_str.c_str(),
                             input_str.size(), &encoded_length);
    if (!fn_failed && length_ok(encoded_length)) {
      buffer.resize(encoded_length);
      intrinsic_default_buffer_ = std::move(buffer);
      intrinsic_default_size_ = encoded_length;
      return false;
    }
    if (fn_failed) {
      error_out = "encode function failed for intrinsic default input '" +
                  shown_input() + "' (" + size_expectation + ")";
    } else {
      error_out = "encode function encoded intrinsic default input '" +
                  shown_input() + "' to " + std::to_string(encoded_length) +
                  " bytes, " + size_expectation;
    }
  } else {
    error_out =
        "encode op has neither VDF nor function for intrinsic default "
        "input '" +
        shown_input() + "'";
  }
  return true;
}

void TypeContext::resolve_cached_values() {
  // Build qualified_base_name_ once: "ext.type" (no parameters)
  qualified_base_name_ = descriptor_->qualified_base_name();

  // Build qualified_name_: "ext.type", "ext.type(N)", or
  // "ext.type('k1=v1,k2=v2,...')".
  // When int_to_params is available, try each integer-valued parameter and,
  // after filling defaults via resolve_params, check if the result reproduces
  // our exact params. If so, use the shorter TYPE(N) form. Otherwise fall back
  // to TYPE('k=v,...').
  qualified_name_ = descriptor_->qualified_base_name();
  if (!key_.parameters().empty()) {
    bool used_shorthand = false;
    if (descriptor_->int_to_params_fn().has_value()) {
      for (unsigned int i = 0; i < key_.parameters().count(); i++) {
        const char *val = key_.parameters().value_data()[i];
        char *end = nullptr;
        errno = 0;
        int64_t n = strtoll(val, &end, 10);
        if (errno != 0 || end == val || *end != '\0') continue;
        std::string result;
        char err[VEF_MAX_ERROR_LEN] = {0};
        if (!descriptor_->int_to_params_fn()->invoke(n, &result, err)) {
          // Check whether TYPE(N) reproduces the stored params. Responsibility
          // for filling in defaults is now split between int_to_params and
          // resolve_params: int_to_params (should) emits only the pair derived
          // from N, so we run resolve_params on its output here to fill the
          // rest before comparing. A type providing int_to_params must also
          // provide resolve_params (enforced at registration), so it is always
          // present here.
          assert(descriptor_->resolve_params_fn().has_value());
          // Validate and normalize int_to_params output before resolving
          // defaults. Missing parameters are allowed; malformed entries are
          // not.
          TypeParameters initial = TypeParameters::from_raw(result);
          if (initial.has_error()) continue;
          ResolvedTypeParams tmp = {};
          char rerr[VEF_MAX_ERROR_LEN] = {0};
          if (descriptor_->resolve_params_fn()->invoke(initial.str(), &tmp,
                                                       rerr, &result))
            continue;
          TypeParameters candidate = TypeParameters::from_raw(result);
          if (!candidate.has_error() && candidate == key_.parameters()) {
            qualified_name_ += "(";
            qualified_name_ += std::to_string(n);
            qualified_name_ += ")";
            used_shorthand = true;
            break;
          }
        }
      }
    }
    if (!used_shorthand) {
      qualified_name_ += "('";
      qualified_name_ += key_.parameters().str();
      qualified_name_ += "')";
    }
  }

  if (!key_.parameters().empty() &&
      descriptor_->resolve_params_fn().has_value()) {
    // Variable-length type with parameters: resolve via callback
    ResolvedTypeParams resolved = {};
    char error_msg[VEF_MAX_ERROR_LEN] = {0};
    if (descriptor_->resolve_params_fn()->invoke(key_.parameters().str(),
                                                 &resolved, error_msg)) {
      // resolve_params failed — fall back to descriptor's base values.
      // This can happen if parameters stored on disk no longer validate
      // (e.g., extension upgraded). The type will be unusable until the
      // column is altered, but we won't crash.
      // TODO(villagesql-production): how should we actually handle this error?
      LogVSQL(WARNING_LEVEL,
              "resolve_params failed for type '%s' (params: %s): %s. "
              "Falling back to descriptor defaults.",
              descriptor_->qualified_base_name().c_str(),
              key_.parameters().str().c_str(), error_msg);
      persisted_length_ = descriptor_->persisted_length();
      max_decode_buffer_length_ = descriptor_->max_decode_buffer_length();
      return;
    }
    persisted_length_ = resolved.persisted_length;
    max_decode_buffer_length_ = resolved.max_decode_buffer_length;
  } else {
    // Fixed-length type or bare variable-length type without parameters
    persisted_length_ = descriptor_->persisted_length();
    max_decode_buffer_length_ = descriptor_->max_decode_buffer_length();
  }
}

const char *TypeParameters::text_error(std::string_view text) {
  if (text.find('\0') != std::string_view::npos)
    return "embedded NUL in type parameters";
  if (text.empty()) return nullptr;
  const CHARSET_INFO *cs = type_parameter_collation();
  int error = 0;
  const size_t length = cs->cset->well_formed_len(
      cs, text.data(), text.data() + text.size(), text.size(), &error);
  if (error || length != text.size())
    return "type parameters must be valid UTF-8";
  return nullptr;
}

void TypeParameters::build_entries() {
  keys_.clear();
  values_.clear();
  c_keys_.clear();
  c_values_.clear();
  if (str_.empty()) return;

  // from_raw() has already checked the text and sorted the keys.
  // Parse "key=value" pairs separated by commas.
  size_t start = 0;
  while (start < str_.size()) {
    size_t comma = str_.find(',', start);
    if (comma == std::string::npos) comma = str_.size();
    std::string pair = str_.substr(start, comma - start);
    size_t eq = pair.find('=');
    if (eq != std::string::npos) {
      keys_.push_back(pair.substr(0, eq));
      values_.push_back(pair.substr(eq + 1));
    } else {
      keys_.push_back(std::move(pair));
      values_.push_back(std::string());
    }
    start = comma + 1;
  }
  c_keys_.reserve(keys_.size());
  for (const auto &k : keys_) {
    c_keys_.push_back(k.c_str());
  }
  c_values_.reserve(values_.size());
  for (const auto &v : values_) {
    c_values_.push_back(v.c_str());
  }
  for (size_t i = 0; i < keys_.size(); ++i) {
    if (keys_[i].empty()) {
      error_ = "empty parameter name";
      return;
    }
    if (values_[i].empty()) {
      error_ = "parameter '" + keys_[i] + "' has no value";
      return;
    }
    // Equal names are adjacent after sorting with the parameter collation.
    if (i > 0 && type_parameter_names_equal(keys_[i], keys_[i - 1])) {
      error_ = "duplicate parameter '" + keys_[i] + "'";
      return;
    }
  }
}

TypeParameters TypeParameters::from_raw(const std::string_view raw) {
  if (const char *error = text_error(raw)) return invalid(error);
  if (raw.empty()) return TypeParameters();

  // Parse "k=v,k=v,..." into pairs, sort by lowercased key, lowercase values,
  // re-serialize. Use the same charset for both lowercasing and sort order.
  const CHARSET_INFO *cs = type_parameter_collation();
  StringPairs pairs;
  size_t start = 0;
  // <= visits an empty token after a trailing comma, so it becomes a nameless
  // parameter. This does not cause an out-of-bounds read: when start == size(),
  // find() returns npos and substr() only errors out for pos > size().
  while (start <= raw.size()) {
    size_t comma = raw.find(',', start);
    if (comma == std::string_view::npos) comma = raw.size();
    size_t eq = raw.find('=', start);
    // A token with no '=' names a parameter but supplies no value. Keep it
    // with an empty value.
    const bool has_value = eq != std::string_view::npos && eq < comma;
    std::string_view key = has_value ? raw.substr(start, eq - start)
                                     : raw.substr(start, comma - start);
    std::string_view value =
        has_value ? raw.substr(eq + 1, comma - eq - 1) : std::string_view();

    // Trim whitespace
    auto trim = [](std::string_view &s) {
      size_t b = s.find_first_not_of(' ');
      size_t e = s.find_last_not_of(' ');
      s = (b == std::string::npos) ? "" : s.substr(b, e - b + 1);
    };
    trim(key);
    trim(value);
    std::string key_str{key};
    std::string value_str{value};
    // Lowercase. casedn() dereferences &s.front(), so it must not be called on
    // an empty string (e.g. a valueless token's empty value).
    if (!key_str.empty()) key_str = casedn(cs, std::move(key_str));
    if (!value_str.empty()) value_str = casedn(cs, std::move(value_str));

    pairs.emplace_back(std::move(key_str), std::move(value_str));
    start = comma + 1;
  }

  // Sort by key using the same charset collation used for lowercasing.
  std::sort(pairs.begin(), pairs.end(), [cs](const auto &a, const auto &b) {
    return my_strnncoll(cs, pointer_cast<const uint8_t *>(a.first.data()),
                        a.first.size(),
                        pointer_cast<const uint8_t *>(b.first.data()),
                        b.first.size()) < 0;
  });

  // Re-serialize
  std::string canonical;
  for (size_t i = 0; i < pairs.size(); i++) {
    if (i > 0) canonical += ',';
    canonical += pairs[i].first;
    canonical += '=';
    canonical += pairs[i].second;
  }

  return TypeParameters(std::move(canonical));
}

std::string TypeParameters::to_json() const {
  // keys_/values_ are already the parsed form of str_, so serialize those
  // rather than re-splitting the canonical string.
  StringPairs pairs;
  pairs.reserve(keys_.size());
  for (size_t i = 0; i < keys_.size(); i++) {
    pairs.emplace_back(keys_[i], values_[i]);
  }
  return json_object_from_pairs(pairs);
}

TypeParameters TypeParameters::from_json(const std::string &json) {
  StringPairs pairs;
  if (json_object_to_pairs(json, &pairs))
    return invalid("invalid type parameter JSON object");

  // Validate the parameters and count the bytes needed for "key=value,...".
  size_t raw_size = 0;
  for (const auto &[key, value] : pairs) {
    if (const char *error = text_error(key)) return invalid(error);
    if (const char *error = text_error(value)) return invalid(error);
    // TODO(villagesql-general): Support commas in parameter values in both
    // the server and SDK parsers/serializers.
    if (key.find_first_of(",=") != std::string::npos ||
        value.find(',') != std::string::npos)
      return invalid("invalid delimiter in stored type parameters");
    raw_size += key.size() + value.size() + 2;  // key=value,
  }

  // Rebuild the raw form so from_raw() applies canonical order and casing.
  std::string raw;
  raw.reserve(raw_size);
  for (const auto &[key, value] : pairs) {
    if (!raw.empty()) raw += ',';
    raw += key;
    raw += '=';
    raw += value;
  }
  return from_raw(raw);
}

}  // namespace villagesql
