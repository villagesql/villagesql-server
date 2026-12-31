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

#include "villagesql/vdf/vdf_handler.h"

#include <algorithm>
#include <type_traits>
#include <utility>
#include <vector>

#include "lex_string.h"
#include "my_sys.h"
#include "mysql/strings/m_ctype.h"
#include "scope_guard.h"
#include "sql/current_thd.h"
#include "sql/derror.h"
#include "sql/item.h"
#include "sql/item_func.h"
#include "sql/item_sum.h"
#include "sql/sql_class.h"
#include "sql/sql_error.h"
#include "sql/sql_udf.h"
#include "sql_string.h"
#include "villagesql/include/error.h"
#include "villagesql/schema/descriptor/type_context.h"
#include "villagesql/types/from_string_inference.h"
#include "villagesql/types/util.h"

namespace villagesql {
namespace vdf {

// Returns true when `arg` is an input the from_string-inference path can
// safely pre-execute at fix_fields time: a constant-for-execution Item whose
// val_str() has no side effects. Today this covers string literals, read-only
// user variables (e.g. @v after `SET @v = '[...]'`) and prepared-statement
// parameters holding a string. A parameter has no value at PREPARE, but a
// statement inferring from one is prepared again at every EXECUTE with the
// values bound (see PsParamValueLoan). If the parameter is
// STRING_VALUE there, we can infer the params from it.
static bool is_inferrable_string_const(Item *arg) {
  if (!arg->const_for_execution()) return false;
  if (arg->type() == Item::STRING_ITEM) return true;
  if (arg->type() == Item::PARAM_ITEM) {
    return down_cast<Item_param *>(arg)->param_state() ==
           Item_param::STRING_VALUE;
  }
  if (arg->type() == Item::FUNC_ITEM &&
      down_cast<Item_func *>(arg)->functype() == Item_func::GUSERVAR_FUNC) {
    return true;
  }
  return false;
}

// The type an argument for a parameter of type `id` is read as. A STRING
// argument is utf8mb4 from VEF_PROTOCOL_5. An extension negotiated at an older
// protocol was built before that, and gets the value's bytes as they are.
static vef_type_id ArgReadType(vef_type_id id, vef_protocol_t protocol) {
  if (id == VEF_TYPE_STRING && protocol < VEF_PROTOCOL_5)
    return VEF_TYPE_BINARY;
  return id;
}

// Returns true if prerun gets arg's value as a constant. These are the same
// arguments a UDF's init reads as constant (udf_handler::call_init_func()),
// without subqueries. When an argument has a ?, prerun waits for EXECUTE (see
// defer_prerun in fix_fields). By then the ? has its value, and the value does
// not change during that execution, so it is treated as a constant too (see
// PsParamValueLoan).
static bool IsPrerunConstArg(Item *arg) {
  if (HasPSParamWithoutValue(arg)) return false;
  if (arg->type() == Item::PARAM_ITEM) return true;
  return arg->const_for_execution() && !arg->has_subquery();
}

template <typename InvalueType>
static bool marshal_args_typed(const vef_signature_t *sig,
                               vef_protocol_t protocol, uint value_count,
                               Item **args, String *buffers,
                               InvalueType *invalues,
                               const bool *args_to_marshal = nullptr);

// Default result-buffer size for STRING/BINARY/CUSTOM returns when the
// extension does not declare its own buffer_size. Most JSON/text results fit in
// 1 KiB, so this avoids a reallocation in the common case.
static constexpr size_t kDefaultResultBufferSize = 1024;

// Result-buffer growth quantum. Reallocations round up to a multiple of this
// so a value that creeps larger row-over-row settles after one grow rather
// than reallocating repeatedly. Must be a power of two.
static constexpr size_t kResultBufferQuantum = 1024;

static size_t RoundUpResultBuffer(size_t needed) {
  return (needed + (kResultBufferQuantum - 1)) & ~(kResultBufferQuantum - 1);
}

vdf_handler::vdf_handler(udf_func *u_d) : m_udf(u_d) {}

bool vdf_handler::returns_string() const {
  return m_udf && m_udf->vdf_func_desc &&
         m_udf->vdf_func_desc->signature->return_type.id == VEF_TYPE_STRING;
}

bool vdf_handler::returns_real() const {
  return m_udf && m_udf->vdf_func_desc &&
         m_udf->vdf_func_desc->signature->return_type.id == VEF_TYPE_REAL;
}

bool vdf_handler::MaybeResizeBuffer(size_t needed) {
  if (needed <= m_result_buffer_size) return false;
  const size_t new_size = RoundUpResultBuffer(needed);
  char *buf = pointer_cast<char *>((*THR_MALLOC)->Alloc(new_size));
  if (buf == nullptr) return true;
  m_result_buffer = buf;
  m_result_buffer_size = new_size;
  return false;
}

bool vdf_handler::fix_fields(THD *thd, Item_result_field *func, uint arg_count,
                             Item **arguments, String *buffers) {
  m_args = arguments;
  m_buffers = buffers;
  m_arg_count = arg_count;

  // resolve_type() derived a scale from the arguments, which only a classic
  // UDF's init function corrects via initid->decimals. A VDF has none, so
  // that scale would round the result away -- to 0 decimals over INT
  // arguments, or over no arguments at all.
  if (returns_real()) func->set_data_type_double();

  // Allocate invalues array for argument marshaling
  if (arg_count > 0) {
    if (m_udf->vdf_protocol >= VEF_PROTOCOL_3) {
      m_invalues = pointer_cast<vef_invalue_t *>(
          (*THR_MALLOC)->Alloc(sizeof(vef_invalue_t) * arg_count));
      if (!m_invalues) return true;
      m_invalues_ptrs = pointer_cast<vef_invalue_t **>(
          (*THR_MALLOC)->Alloc(sizeof(vef_invalue_t *) * arg_count));
      if (!m_invalues_ptrs) return true;
      for (uint i = 0; i < arg_count; i++) {
        m_invalues_ptrs[i] = &m_invalues[i];
      }
    } else {
      m_invalues_v1 = pointer_cast<vef_invalue_v1_t *>(
          (*THR_MALLOC)->Alloc(sizeof(vef_invalue_v1_t) * arg_count));
      if (!m_invalues_v1) return true;
    }
  }

  // Allocate error message buffer (always needed)
  m_error_msg = pointer_cast<char *>((*THR_MALLOC)->Alloc(VEF_MAX_ERROR_LEN));
  if (!m_error_msg) return true;
  m_error_msg[0] = '\0';

  // Allocate result buffer only for types that need it (STRING/BINARY/CUSTOM)
  const vef_type_id return_type =
      m_udf->vdf_func_desc->signature->return_type.id;
  if (return_type == VEF_TYPE_STRING || return_type == VEF_TYPE_BINARY ||
      return_type == VEF_TYPE_CUSTOM) {
    size_t needed = m_udf->vdf_func_desc->buffer_size > 0
                        ? m_udf->vdf_func_desc->buffer_size
                        : kDefaultResultBufferSize;
    // STRING-returning VDFs whose argument is a custom type (e.g. the type's
    // to_string / decode VDF) emit output whose size scales with the input
    // value, bounded by max_decode_buffer_length on the argument's
    // TypeContext.  Raise the buffer to fit so that, for example,
    // SVECTOR::to_string(v) has room to decode a wide vector.  prerun can
    // still grow the buffer further below if it requests more, and val_str
    // grows it at row time if the VDF reports its output did not fit.
    //
    // BINARY-returning VDFs whose argument is a custom type start from the
    // argument's stored size, field_buffer_length() on its TypeContext, so the
    // type's to_binary fits without a second call.  Another BINARY-returning
    // VDF, such as a hash, may return something else, and val_str grows the
    // buffer at row time if its output did not fit.
    if (return_type == VEF_TYPE_STRING || return_type == VEF_TYPE_BINARY) {
      for (uint i = 0; i < arg_count; i++) {
        const auto *tc = m_args[i]->get_type_context();
        if (tc == nullptr) continue;
        const int64_t len = return_type == VEF_TYPE_STRING
                                ? tc->max_decode_buffer_length()
                                : tc->field_buffer_length();
        if (len > 0) needed = std::max(needed, static_cast<size_t>(len));
      }
    }
    if (MaybeResizeBuffer(needed)) return true;
  }

  m_context.protocol = m_udf->vdf_protocol;
  m_vdf_args.user_data = nullptr;
  m_vdf_args.value_count = static_cast<int>(arg_count);
  if (m_udf->vdf_protocol >= VEF_PROTOCOL_3) {
    m_vdf_args.values = m_invalues_ptrs;
  } else {
    m_vdf_args.values_v1 = m_invalues_v1;
  }

  // Validate and convert VDF arguments (custom type handling).
  // We resolve unknown type params from sibling args by default, then infer
  // return type params from the args, as written into return_params. If the
  // function carries a bind_and_check_types hook, the hook resolves those
  // params and returned params instead.
  const vef_signature_t *signature = m_udf->vdf_func_desc->signature;
  const vef_bind_types_func_t bind_and_check =
      m_udf->vdf_func_desc->protocol >= VEF_PROTOCOL_5
          ? m_udf->vdf_func_desc->bind_and_check_types
          : nullptr;
  villagesql::TypeParameters return_params;

  // In a prepared statement, a call is resolved here once, at PREPARE, and
  // every EXECUTE reuses it, unless the statement is marked to be prepared
  // again at each EXECUTE. Prerun and postrun keep per-execution state, so they
  // need that, and so does a bind_and_check_types hook, which may read a
  // constant argument's value (a ? or a user variable) that the next EXECUTE
  // changes. A check deferred to EXECUTE marks it too (DeferUntilReprepare).
  // The extension cannot be uninstalled while a prepared statement holds one
  // of its VDFs, so a call resolved once stays valid.
  if (m_udf->vdf_func_desc->prerun || m_udf->vdf_func_desc->postrun ||
      bind_and_check != nullptr) {
    villagesql::MarkVdfStatementForReprepare(thd);
  }

  // A postponed call waits for the statement to be prepared again with its
  // parameter values: inference and prerun are skipped too, and the return
  // type is set below with its params unknown.
  bool postponed = false;
  if (signature != nullptr &&
      villagesql::ValidateAndConvertVDFArguments(
          thd, m_udf->name.str, to_string_view(m_udf->extension_name),
          m_udf->vdf_protocol, arg_count, m_args, signature, &return_params,
          bind_and_check, m_context, &postponed)) {
    return true;
  }

  // Constant inference.
  //
  // If the return type's params are still unknown after type disambiguation
  // rules and the call is a deterministic one-argument VDF returning a
  // parameterized type on a constant, such as
  // `<TYPE>::from_string(<string-const>)` or
  // `<TYPE>::from_binary(<binary-const>)`, we pre-execute the VDF here to learn
  // the params from the constant. The SDK wrapper writes the inferred canonical
  // params back through vef_inferred_type_params_t; we bind them to
  // return_params so SetVDFReturnTypeContext below populates the outer call's
  // return TypeContext. The VDF re-runs at row time on the original argument,
  // this time with known params, and encodes normally.
  //
  // "String const" here covers string literals, user variables and string
  // prepared-statement parameters, i.e. anything is_inferrable_string_const()
  // accepts. Only a STRING or BINARY parameter is pre-executed, with the
  // constant read as the VDF reads it at row time; a varargs call marshals a
  // string constant as STRING. A BINARY parameter also takes a hexadecimal or
  // bit literal.
  // The deterministic flag only exists as of VEF_PROTOCOL_3; older descriptors
  // leave that byte uninitialized, so guard the read on the protocol version.
  // A VDF with a prerun is not pre-executed here: this call would run before
  // its prerun has set up the state the VDF reads (user_data).
  const vef_type_id param_id =
      signature != nullptr && signature->param_count == 1
          ? signature->params[0].id
          : VEF_TYPE_STRING;
  if (!postponed && signature != nullptr && return_params.empty() &&
      signature->return_type.id == VEF_TYPE_CUSTOM &&
      m_udf->vdf_func_desc->protocol >= VEF_PROTOCOL_3 &&
      m_udf->vdf_func_desc->deterministic &&
      m_udf->vdf_func_desc->prerun == nullptr && arg_count == 1 &&
      (param_id == VEF_TYPE_STRING || param_id == VEF_TYPE_BINARY) &&
      (is_inferrable_string_const(arguments[0]) ||
       (param_id == VEF_TYPE_BINARY &&
        arguments[0]->type() == Item::HEX_BIN_ITEM &&
        arguments[0]->const_for_execution()))) {
    TypeInferenceSnapshot snap;
    if (!LookupTypeForInference(to_string_view(m_udf->extension_name),
                                signature->return_type.custom_type, &snap) &&
        snap.is_parameterized && snap.max_persisted_length > 0) {
      // The params come from the argument's value. Only a literal keeps that
      // value from one EXECUTE to the next.
      if (arguments[0]->type() != Item::STRING_ITEM &&
          arguments[0]->type() != Item::HEX_BIN_ITEM) {
        villagesql::MarkVdfStatementForReprepare(thd);
      }
      String tmp;
      String *val = ReadVdfValue(ArgReadType(param_id, m_udf->vdf_protocol),
                                 arguments[0], &tmp);
      if (val == nullptr && thd->is_error()) return true;
      if (val != nullptr && !arguments[0]->null_value) {
        TypeParameters inferred;
        // We will discard the encoded bytes when we infer the parameters so as
        // not to handle this as a special case when the data would have
        // encoded. That is, the buffer presented then would have pre-encoded
        // data, and thus try to encode it again, resulting in corrupted data.
        // The cost of this simpler code execution flow is a single call to the
        // encode function.
        std::string encoded_bytes;
        if (!villagesql::InferFromConstant(
                thd, snap.max_persisted_length, m_udf->vdf_func_desc,
                m_udf->vdf_protocol, param_id,
                std::string_view(val->ptr(), val->length()), &inferred,
                &encoded_bytes)) {
          return_params = std::move(inferred);
        } else if (current_thd->is_error()) {
          // InferFromConstant surfaced a real error (malformed literal,
          // wrapper bug, etc.).
          return true;
        }
        // Else: inference produced no params (e.g., type didn't register
        // params_to_strings). Fall through; SetVDFReturnTypeContext below
        // will receive an empty return_params, and downstream code will
        // surface the existing ambiguity error if needed.
      }
    }
  }

  // Steps after prerun can still fail. The caller then drops this handler
  // without calling cleanup(), so run postrun here to free prerun's state. A
  // failed prerun does not get a postrun; it must clean up after itself.
  bool prerun_completed = false;
  auto postrun_guard = create_scope_guard([&] {
    if (prerun_completed) RunPostrun();
  });

  // Call prerun if present, except at PREPARE when an argument has a ? with no
  // value. Such a ? looks like a STRING to prerun, so its checks cannot work
  // yet. We defer prerun until EXECUTE, when the ? has the type of the value
  // bound to it. udf_handler::fix_fields defers a UDF's init at PREPARE when
  // any argument is not constant, e.g. a column. We defer only for an argument
  // with a ?, because a column's type is known at PREPARE and prerun can check
  // it there. A call whose bind hook is postponed defers prerun too. A VDF
  // without prerun has nothing to defer, so a ? alone does not make its
  // statement prepare again at EXECUTE.
  const bool defer_prerun =
      postponed ||
      (m_udf->vdf_func_desc->prerun != nullptr &&
       std::any_of(
           m_args, m_args + arg_count,
           [](Item *arg) { return villagesql::HasPSParamWithoutValue(arg); }) &&
       villagesql::DeferUntilReprepare(thd));
  if (!defer_prerun && m_udf->vdf_func_desc->prerun != nullptr) {
    if (RunPrerun(thd, &prerun_completed)) return true;
  }

  // Set return type_context if this VDF returns a custom type. Pass the
  // return_params inferred from args via the call to
  // ValidateAndConvertVDFArguments.
  if (signature != nullptr && signature->return_type.id == VEF_TYPE_CUSTOM) {
    villagesql::SetVDFReturnTypeContext(thd,
                                        to_string_view(m_udf->extension_name),
                                        signature, func, &return_params);
    m_return_type_context = func->get_type_context();

    // A result whose params are still unknown at the first PREPARE may take
    // them from the value of a ? at EXECUTE, e.g. from_string(?), so the
    // statement must be prepared again with the value bound.
    if (m_return_type_context != nullptr &&
        m_return_type_context->is_unknown() &&
        std::any_of(m_args, m_args + arg_count, [](Item *arg) {
          return villagesql::HasPSParamWithoutValue(arg);
        })) {
      villagesql::DeferUntilReprepare(thd);
    }

    // CUSTOM-returning VDFs (e.g. the type's from_string / encode VDF) emit
    // output that fits the resolved return type's field. For a
    // fixed-length or parameter-resolved type that is persisted_length, unknown
    // until SetVDFReturnTypeContext above resolves it from return_params; for a
    // variable-length type it is the type's max_persisted_length upper bound.
    // field_buffer_length() returns the right one. Grow the buffer to fit so
    // that, for example, SVECTOR::from_string('[…1024 floats…]') has room to
    // encode a wide vector. Mirrors the input-side growth done above for
    // STRING-returning VDFs. prerun may still have grown the buffer further;
    // keep the max.
    if (m_return_type_context != nullptr) {
      const int64_t buffer_len = m_return_type_context->field_buffer_length();
      assert(!m_return_type_context->is_variable_length() || buffer_len > 0);
      if (buffer_len > 0 &&
          MaybeResizeBuffer(static_cast<size_t>(buffer_len))) {
        return true;
      }

      // The item's declared width came from resolve_type(), which ran before
      // this function and so sized the result from the widest argument: the
      // only measure available before the return type was settled. Now that it
      // is settled, set the width to what the type says.
      if (buffer_len > 0 &&
          static_cast<uint32>(buffer_len) != func->max_length) {
        func->max_length = static_cast<uint32>(buffer_len);
      }
    }
  }

  m_resolved_result_buffer = m_result_buffer;
  m_resolved_result_buffer_size = m_result_buffer_size;

  // cleanup() runs postrun only if prerun had its turn here.
  m_active = !defer_prerun;
  m_prerun_ran = !defer_prerun;
  postrun_guard.release();
  return false;
}

bool vdf_handler::RunPrerun(THD *thd, bool *needs_postrun) {
  assert(m_udf->vdf_func_desc->prerun != nullptr);
  if (needs_postrun) {
    *needs_postrun = false;
  }
  const vef_signature_t *signature = m_udf->vdf_func_desc->signature;
  const uint arg_count = m_arg_count;

  vef_prerun_args_t prerun_args{};
  prerun_args.arg_count = arg_count;
  prerun_args.deprecated_const_values = nullptr;
  prerun_args.deprecated_const_lengths = nullptr;

  // Populate arg_types from Item types
  vef_type_t *arg_types = nullptr;
  if (arg_count > 0) {
    arg_types = pointer_cast<vef_type_t *>(
        (*THR_MALLOC)->Alloc(sizeof(vef_type_t) * arg_count));
    if (!arg_types) return true;
    for (uint i = 0; i < arg_count; i++) {
      auto *tc = m_args[i]->get_type_context();
      if (tc != nullptr) {
        arg_types[i].id = VEF_TYPE_CUSTOM;
        arg_types[i].custom_type = tc->type_name().c_str();
      } else {
        arg_types[i].id = villagesql::InferArgTypeId(m_args[i]);
        arg_types[i].custom_type = nullptr;
      }
    }
  }
  prerun_args.arg_types = arg_types;

  // From VEF_PROTOCOL_5, prerun sees each constant argument's value,
  // marshalled as the VDF will receive it. As a UDF's init does, this
  // evaluates the constant once more than the rows do.
  std::vector<String> const_buffers;
  if (m_udf->vdf_protocol >= VEF_PROTOCOL_5 && signature != nullptr &&
      arg_count > 0) {
    auto *is_const =
        pointer_cast<bool *>((*THR_MALLOC)->Alloc(sizeof(bool) * arg_count));
    auto *const_invalues = pointer_cast<vef_invalue_t *>(
        (*THR_MALLOC)->Alloc(sizeof(vef_invalue_t) * arg_count));
    auto *const_args = pointer_cast<const vef_invalue_t **>(
        (*THR_MALLOC)->Alloc(sizeof(vef_invalue_t *) * arg_count));
    if (!is_const || !const_invalues || !const_args) return true;
    for (uint i = 0; i < arg_count; i++) {
      is_const[i] = IsPrerunConstArg(m_args[i]);
    }
    const_buffers.resize(arg_count);
    if (marshal_args_typed(signature, m_udf->vdf_protocol, arg_count, m_args,
                           const_buffers.data(), const_invalues, is_const) ||
        thd->is_error()) {
      return true;
    }
    for (uint i = 0; i < arg_count; i++) {
      const_args[i] = is_const[i] ? &const_invalues[i] : nullptr;
    }
    prerun_args.const_args = const_args;
  }

  char error_msg[VEF_MAX_ERROR_LEN] = {0};
  vef_prerun_result_t prerun_result{};
  prerun_result.type = VEF_RESULT_VALUE;
  prerun_result.error_msg = error_msg;
  prerun_result.result_buffer_size = 0;
  prerun_result.user_data = nullptr;

  m_udf->vdf_func_desc->prerun(&m_context, &prerun_args, &prerun_result);

  if (prerun_result.type == VEF_RESULT_WARNING ||
      prerun_result.type == VEF_RESULT_ERROR) {
    my_error(ER_CANT_INITIALIZE_UDF, MYF(0), m_udf->name.str,
             error_msg[0] ? error_msg : "prerun failed");
    return true;
  }

  // Store user_data for subsequent calls
  m_vdf_args.user_data = prerun_result.user_data;
  if (needs_postrun) *needs_postrun = true;

  // Handle buffer size request. The vdf_fail_after_prerun debug point forces
  // a failure here so tests can check that postrun still runs.
  DBUG_EXECUTE_IF("vdf_fail_after_prerun", {
    my_error(ER_OUT_OF_RESOURCES, MYF(0));
    return true;
  });
  return MaybeResizeBuffer(prerun_result.result_buffer_size);
}

bool vdf_handler::MaybeRerunPrerun() {
  if (m_active) return false;
  THD *thd = current_thd;
  if (thd->is_error()) return true;
  if (m_udf->vdf_func_desc->prerun == nullptr) {
    m_active = true;
    return false;
  }
  bool needs_postrun = false;
  bool failed = RunPrerun(thd, &needs_postrun);
  // cleanup() runs postrun for this statement, also when a step after prerun
  // failed, but not when prerun itself failed. A failed prerun is retried on
  // the next row, so that under INSERT IGNORE each row raises its own error.
  m_active = needs_postrun;
  return failed;
}

void vdf_handler::clear() {
  // See marshal_args().
  if (should_assert_if_false(m_prerun_ran)) return;
  if (MaybeRerunPrerun()) return;
  m_udf->vdf_func_desc->clear(&m_context, &m_vdf_args);
}

void vdf_handler::accumulate(bool *null_value) {
  if (marshal_args()) {
    *null_value = true;
    return;
  }
  vef_vdf_result_t result{};
  result.type = VEF_RESULT_VALUE;
  m_error_msg[0] = '\0';
  result.error_msg = m_error_msg;
  m_udf->vdf_func_desc->accumulate(&m_context, &m_vdf_args, &result);
  switch (result.type) {
    case VEF_RESULT_VALUE:
      *null_value = false;
      return;
    case VEF_RESULT_WARNING:
      push_warning_printf(
          current_thd, Sql_condition::SL_WARNING, ER_UDF_ERROR,
          "VDF error in function '%s': %s", m_udf->name.str,
          m_error_msg[0] != '\0' ? m_error_msg : "unknown error");
      *null_value = true;
      return;
    case VEF_RESULT_ERROR:
      my_printf_error(ER_UDF_ERROR, "VDF error in function '%s': %s", MYF(0),
                      m_udf->name.str,
                      m_error_msg[0] != '\0' ? m_error_msg : "unknown error");
      *null_value = true;
      return;
    default:
      *null_value = false;
      return;
  }
}

void vdf_handler::cleanup() {
  if (m_active) RunPostrun();
  m_active = false;
  // A buffer grown at row time is freed with the execution's memory, and a
  // prepared statement or stored routine runs this handler again.
  m_result_buffer = m_resolved_result_buffer;
  m_result_buffer_size = m_resolved_result_buffer_size;
}

void vdf_handler::RunPostrun() {
  if (m_udf->vdf_func_desc->postrun == nullptr) return;
  vef_postrun_args_t postrun_args{};
  postrun_args.user_data = m_vdf_args.user_data;
  char error_msg[VEF_MAX_ERROR_LEN] = {0};
  vef_postrun_result_t postrun_result{};
  postrun_result.type = VEF_RESULT_VALUE;
  postrun_result.error_msg = error_msg;
  m_udf->vdf_func_desc->postrun(&m_context, &postrun_args, &postrun_result);
  m_vdf_args.user_data = nullptr;

  // The result fields are part of protocol 5, not a later one: v5 extensions
  // already report through them (stable_sdk/v5's auto_postrun sets
  // VEF_RESULT_ERROR on an exception), and the server used to ignore it.
  if (m_udf->vdf_protocol < VEF_PROTOCOL_5) return;
  // Postrun runs after the statement's outcome is decided, so a failure cannot
  // fail the statement. A warning raised here would not reach the client
  // either. Log the failure instead.
  if (postrun_result.type != VEF_RESULT_ERROR) return;
  LogVSQL(WARNING_LEVEL, "postrun of function '%s' failed: %s", m_udf->name.str,
          error_msg[0] != '\0' ? error_msg : "postrun failed");
}

// Returns true if an argument could not be converted for the VDF; the error is
// already reported. If args_to_marshal is given, only the arguments it marks
// are marshalled, and the others are left as they are.
template <typename InvalueType>
static bool marshal_args_typed(const vef_signature_t *sig,
                               vef_protocol_t protocol, uint value_count,
                               Item **args, String *buffers,
                               InvalueType *invalues,
                               const bool *args_to_marshal) {
  for (unsigned int i = 0; i < value_count; i++) {
    if (args_to_marshal != nullptr && !args_to_marshal[i]) continue;
    Item *arg_item = args[i];
    vef_type_id param_type;
    if (sig->params != nullptr && i < sig->param_count) {
      param_type = sig->params[i].id;
    } else {
      // Varargs: no per-slot signature, so infer the type from the Item.
      // ValidateAndConvertVDFArguments already rejects arg-count mismatches
      // for fixed-arity functions, so this branch only fires for varargs.
      param_type = villagesql::InferArgTypeId(arg_item);
    }
    invalues[i].type = param_type;

    switch (param_type) {
      case VEF_TYPE_INT: {
        longlong val = arg_item->val_int();
        invalues[i].is_null = arg_item->null_value;
        invalues[i].int_value = val;
        break;
      }
      case VEF_TYPE_REAL: {
        double val = arg_item->val_real();
        invalues[i].is_null = arg_item->null_value;
        invalues[i].real_value = val;
        break;
      }
      case VEF_TYPE_STRING: {
        // From VEF_PROTOCOL_5 a STRING argument is utf8mb4 text: converted
        // from any other charset, and a binary one must already be valid
        // utf8mb4.
        String *arg_str = villagesql::ReadVdfValue(
            ArgReadType(VEF_TYPE_STRING, protocol), arg_item, &buffers[i]);
        if (arg_str == nullptr && !arg_item->null_value) return true;
        if (arg_item->null_value || arg_str == nullptr) {
          invalues[i].is_null = true;
          invalues[i].str_value = nullptr;
          invalues[i].str_len = 0;
        } else {
          invalues[i].is_null = false;
          invalues[i].str_value = arg_str->ptr();
          invalues[i].str_len = arg_str->length();
        }
        break;
      }
      case VEF_TYPE_BINARY: {
        // BINARY needs VEF_PROTOCOL_5, so it never uses the v1 layout, which
        // has no field for it.
        if constexpr (!std::is_same_v<InvalueType, vef_invalue_v1_t>) {
          // A BINARY argument is the bytes as they are, never converted.
          String *arg_str =
              villagesql::ReadVdfValue(VEF_TYPE_BINARY, arg_item, &buffers[i]);
          if (arg_str == nullptr && !arg_item->null_value) return true;
          if (arg_item->null_value || arg_str == nullptr) {
            invalues[i].is_null = true;
            invalues[i].binary_value = nullptr;
            invalues[i].binary_len = 0;
          } else {
            invalues[i].is_null = false;
            invalues[i].binary_value =
                reinterpret_cast<const unsigned char *>(arg_str->ptr());
            invalues[i].binary_len = arg_str->length();
          }
        } else {
          assert(false);
          invalues[i].is_null = true;
        }
        break;
      }
      case VEF_TYPE_CUSTOM:
      default: {
        String *arg_str = arg_item->val_str(&buffers[i]);

        // Only set the type parameters in protocol 2 or greater.
        if constexpr (!std::is_same_v<InvalueType, vef_invalue_v1_t>) {
          const auto *tc = arg_item->get_type_context();
          if (tc != nullptr) {
            invalues[i].type_params = tc->parameters().abi_params();
          } else {
            invalues[i].type_params = vef_type_params_t{};
          }
        }
        if (arg_item->null_value || arg_str == nullptr) {
          invalues[i].is_null = true;
          invalues[i].bin_value = nullptr;
          invalues[i].bin_len = 0;
        } else {
          invalues[i].is_null = false;
          invalues[i].bin_value =
              reinterpret_cast<const unsigned char *>(arg_str->ptr());
          invalues[i].bin_len = arg_str->length();
        }
        break;
      }
    }
  }
  return false;
}

bool vdf_handler::marshal_args() {
  // Prerun must have run. fix_fields defers it only at a first PREPARE, which
  // marks the statement to be prepared again at every EXECUTE, with a new
  // handler whose prerun runs.
  if (should_assert_if_false(m_prerun_ran)) {
    villagesql_error("internal: function '%s' called before its prerun", MYF(0),
                     m_udf->name.str);
    return true;
  }
  if (MaybeRerunPrerun()) return true;
  const vef_signature_t *sig = m_udf->vdf_func_desc->signature;
  if (m_udf->vdf_protocol >= VEF_PROTOCOL_3) {
    return marshal_args_typed(sig, m_udf->vdf_protocol, m_vdf_args.value_count,
                              m_args, m_buffers, m_invalues);
  }
  return marshal_args_typed(sig, m_udf->vdf_protocol, m_vdf_args.value_count,
                            m_args, m_buffers, m_invalues_v1);
}

template <typename T>
bool vdf_handler::invoke_numeric(T *out_value, bool *null_value) {
  if (marshal_args()) {
    *null_value = true;
    return false;
  }

  // Set up result structure (numeric types use the union, not the buffer)
  vef_vdf_result_t result{};
  result.type = VEF_RESULT_VALUE;
  m_error_msg[0] = '\0';
  result.error_msg = m_error_msg;

  // Call the VDF function
  m_udf->vdf_func_desc->vdf(&m_context, &m_vdf_args, &result);

  // Handle result
  switch (result.type) {
    case VEF_RESULT_VALUE:
      if constexpr (std::is_same_v<T, double>) {
        *out_value = result.real_value;
      } else {
        *out_value = result.int_value;
      }
      *null_value = false;
      return true;
    case VEF_RESULT_NULL:
      *null_value = true;
      return false;
    case VEF_RESULT_WARNING:
      push_warning_printf(
          current_thd, Sql_condition::SL_WARNING, ER_UDF_ERROR,
          "VDF error in function '%s': %s", m_udf->name.str,
          m_error_msg[0] != '\0' ? m_error_msg : "unknown error");
      *null_value = true;
      return false;
    case VEF_RESULT_ERROR:
      my_printf_error(ER_UDF_ERROR, "VDF error in function '%s': %s", MYF(0),
                      m_udf->name.str,
                      m_error_msg[0] != '\0' ? m_error_msg : "unknown error");
      *null_value = true;
      return false;
  }
  *null_value = true;
  return false;
}

// Explicit template instantiations
template bool vdf_handler::invoke_numeric<double>(double *, bool *);
template bool vdf_handler::invoke_numeric<longlong>(longlong *, bool *);

double vdf_handler::val_real(bool *null_value) {
  double result = 0.0;
  invoke_numeric(&result, null_value);
  return result;
}

longlong vdf_handler::val_int(bool *null_value) {
  longlong result = 0LL;
  invoke_numeric(&result, null_value);
  return result;
}

String *vdf_handler::result_string(const char *res, size_t res_length,
                                   String *str, String *save_str,
                                   const CHARSET_INFO *charset) {
  String *res_str = nullptr;
  if (res == str->ptr()) {
    res_str = str;
    res_str->length(res_length);
    res_str->set_charset(charset);
  } else {
    res_str = save_str;
    res_str->set(res, res_length, charset);
  }
  return res_str;
}

String *vdf_handler::val_str(String *str, String *save_str,
                             const char *func_name,
                             const CHARSET_INFO *charset) {
  if (marshal_args()) return nullptr;

  const vef_type_id return_type =
      m_udf->vdf_func_desc->signature->return_type.id;
  const bool is_binary = (return_type == VEF_TYPE_CUSTOM);

  // Call the VDF, growing the result buffer and retrying once if the VDF
  // reports (via actual_len) that its output did not fit. The SDK result
  // wrappers follow an snprintf-style contract: they copy what fits but set
  // actual_len to the full size that *would* have been written. One retry
  // always suffices because actual_len tells us exactly how large the buffer
  // must be. marshal_args() stays outside the loop: the re-invocation runs on
  // the already-marshaled arguments (aggregates re-serialize their accumulated
  // state; deterministic scalars reproduce the same bytes).
  vef_vdf_result_t result{};
  for (int attempt = 0; attempt < 2; ++attempt) {
    result = vef_vdf_result_t{};
    result.type = VEF_RESULT_VALUE;
    result.actual_len = 0;
    m_error_msg[0] = '\0';
    result.error_msg = m_error_msg;

    if (is_binary) {
      result.bin_buf = reinterpret_cast<unsigned char *>(m_result_buffer);
      result.max_bin_len = m_result_buffer_size;
      result.alt_bin_buf = nullptr;
      if (m_return_type_context != nullptr) {
        result.type_params = m_return_type_context->parameters().abi_params();
      } else {
        result.type_params = vef_type_params_t{};
      }
    } else if (return_type == VEF_TYPE_BINARY) {
      result.binary_buf = reinterpret_cast<unsigned char *>(m_result_buffer);
      result.max_binary_len = m_result_buffer_size;
      result.alt_binary_buf = nullptr;
    } else {
      result.str_buf = m_result_buffer;
      result.max_str_len = m_result_buffer_size;
      result.alt_str_buf = nullptr;
    }

    m_udf->vdf_func_desc->vdf(&m_context, &m_vdf_args, &result);

    if (result.type != VEF_RESULT_VALUE ||
        result.actual_len <= m_result_buffer_size) {
      break;
    }

    // The output overflowed our buffer. Grow to fit and retry once.
    if (attempt == 1) {
      // A well-behaved VDF reports a stable size, so the grown buffer must
      // fit. Guard against a pathological VDF rather than loop forever.
      my_printf_error(ER_UDF_ERROR,
                      "VDF result for function '%s' did not fit after resize",
                      MYF(0), func_name);
      return nullptr;
    }
    // Mirror MySQL's built-in string functions (e.g. CONCAT, REPEAT): a result
    // larger than max_allowed_packet is a row-level warning and NULL, not a
    // fatal error that aborts the statement.
    if (result.actual_len > current_thd->variables.max_allowed_packet) {
      push_warning_printf(
          current_thd, Sql_condition::SL_WARNING,
          ER_WARN_ALLOWED_PACKET_OVERFLOWED,
          ER_THD(current_thd, ER_WARN_ALLOWED_PACKET_OVERFLOWED), func_name,
          current_thd->variables.max_allowed_packet);
      return nullptr;
    }
    if (MaybeResizeBuffer(result.actual_len)) return nullptr;
  }

  // Handle result
  switch (result.type) {
    case VEF_RESULT_VALUE: {
      char *res;
      if (is_binary) {
        res = result.alt_bin_buf ? reinterpret_cast<char *>(*result.alt_bin_buf)
                                 : reinterpret_cast<char *>(result.bin_buf);
      } else if (return_type == VEF_TYPE_BINARY) {
        res = result.alt_binary_buf
                  ? reinterpret_cast<char *>(*result.alt_binary_buf)
                  : reinterpret_cast<char *>(result.binary_buf);
      } else {
        res = result.alt_str_buf ? *result.alt_str_buf : result.str_buf;
        // A STRING result must be utf8mb4. Before VEF_PROTOCOL_6, its bytes
        // pass through.
        if (m_udf->vdf_protocol >= VEF_PROTOCOL_6 &&
            !String(res, result.actual_len, charset).is_valid_string(charset)) {
          ReportInvalidCharacterString(charset, res, result.actual_len);
          return nullptr;
        }
      }
      return result_string(res, result.actual_len, str, save_str, charset);
    }
    case VEF_RESULT_NULL:
      return nullptr;
    case VEF_RESULT_WARNING:
      push_warning_printf(
          current_thd, Sql_condition::SL_WARNING, ER_UDF_ERROR,
          "VDF error in function '%s': %s", func_name,
          m_error_msg[0] != '\0' ? m_error_msg : "unknown error");
      return nullptr;
    case VEF_RESULT_ERROR:
      my_printf_error(ER_UDF_ERROR, "VDF error in function '%s': %s", MYF(0),
                      func_name,
                      m_error_msg[0] != '\0' ? m_error_msg : "unknown error");
      return nullptr;
  }
  return nullptr;
}

// Returns true if any of the items in `item_list` is a VDF
// call, scalar or aggregate.
static bool CallsVdf(Item *item_list) {
  for (Item *item = item_list; item != nullptr; item = item->next_free) {
    if (item->type() == Item::FUNC_ITEM &&
        down_cast<Item_func *>(item)->functype() == Item_func::UDF_FUNC &&
        down_cast<Item_udf_func *>(item)->is_vdf()) {
      return true;
    }
    if (item->type() == Item::SUM_FUNC_ITEM &&
        down_cast<Item_sum *>(item)->sum_func() == Item_sum::UDF_SUM_FUNC &&
        down_cast<Item_udf_sum *>(item)->is_vdf()) {
      return true;
    }
  }
  return false;
}

PsParamValueLoan::PsParamValueLoan(Item *item_list, Item_param **to,
                                   Item_param **from, uint count) {
  if (from == nullptr || !CallsVdf(item_list)) return;
  m_to = to;
  m_from = from;
  m_count = count;
  // TODO(villagesql-general): add a binary-protocol client test for a value
  // sent with mysql_stmt_send_long_data() (LONG_DATA_VALUE), which is lent
  // like any other.
  for (uint i = 0; i < m_count; i++) {
    m_to[i]->set_param_type_and_swap_value(m_from[i]);
    m_to[i]->sync_clones();
    m_from[i]->sync_clones();
  }
}

PsParamValueLoan::~PsParamValueLoan() {
  for (uint i = 0; i < m_count; i++) {
    m_from[i]->set_param_type_and_swap_value(m_to[i]);
    m_from[i]->sync_clones();
    m_to[i]->sync_clones();
  }
}

}  // namespace vdf
}  // namespace villagesql
