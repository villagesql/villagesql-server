// Copyright (c) 2026 VillageSQL Contributors
//
// This program is free software; you can redistribute it and/or
// modify it under the terms of the GNU General Public License
// as published by the Free Software Foundation; either version 2
// of the License, or (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program; if not, see <https://www.gnu.org/licenses/>.

#ifndef VILLAGESQL_TYPES_FROM_STRING_INFERENCE_H
#define VILLAGESQL_TYPES_FROM_STRING_INFERENCE_H

#include <cstdint>
#include <string>
#include <string_view>

#include "villagesql/schema/descriptor/type_context.h"
#include "villagesql/sdk/include/villagesql/abi/types.h"

class THD;

namespace villagesql {

// Snapshot of the TypeDescriptor fields the inference path needs. Copied out
// of the victionary through a read guard so callers don't retain a pointer into
// the registry. Populated by LookupTypeForInference().
struct TypeInferenceSnapshot {
  bool is_parameterized;
  int64_t max_persisted_length;
};

// Reads the (extension, type) entry from the victionary through a read guard,
// copies the inference-relevant fields into *out, ends the guard, and
// returns false. Returns true if the registry is not initialized or the
// type is not registered (and *out is untouched).
bool LookupTypeForInference(std::string_view extension_name,
                            std::string_view type_name,
                            TypeInferenceSnapshot *out);

// Pre-executes a VDF returning a parameterized type on a constant at fix_fields
// time, and returns the inferred TypeParameters along with the encoded bytes
// the VDF produced. The constant is passed as text when arg_type is
// VEF_TYPE_STRING and as bytes when it is VEF_TYPE_BINARY; the caller decides,
// since a varargs VDF has no parameter list to read it from.
//
// The VDF is called with its type params unknown; an encode VDF gets
// MaybeParams<P> in the unknown state. The SDK wrapper writes the inferred
// canonical "k=v,k=v" params string back through the
// vef_inferred_type_params_t channel on vef_vdf_result_t.
// protocol is the extension's, which decides the text rule for those params.
//
// Returns false on success; out_inferred holds the inferred TypeParameters
// and out_encoded_bytes holds the encoded binary value (length-trimmed).
//
// Returns true if inference is not possible (e.g., max_persisted_length <= 0,
// the type didn't register params_to_strings, the extension didn't infer, or
// the input was NULL). Caller should fall through to its existing ambiguity
// error path.
//
// Returns true and calls my_error() if the VDF signaled a warning or error
// (malformed literal, etc.), which is a fix_fields-time failure for the
// constant inference case.
// TODO(villagesql-general): rename this file to something like
// constant_inference.h.
bool InferFromConstant(THD *thd, int64_t max_persisted_length,
                       const vef_func_desc_t *encode_vdf,
                       vef_protocol_t protocol, vef_type_id arg_type,
                       std::string_view constant, TypeParameters *out_inferred,
                       std::string *out_encoded_bytes);

}  // namespace villagesql

#endif  // VILLAGESQL_TYPES_FROM_STRING_INFERENCE_H
