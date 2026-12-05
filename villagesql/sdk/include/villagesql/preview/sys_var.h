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

// =============================================================================
// PREVIEW CAPABILITY — UNSTABLE API
// =============================================================================
// This header is part of the VEF preview surface. Its API and ABI may change
// or be removed without notice. See villagesql/preview/README.md for details.
// =============================================================================

#ifndef VILLAGESQL_PREVIEW_SYS_VAR_H
#define VILLAGESQL_PREVIEW_SYS_VAR_H

#include <array>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>
#include <type_traits>

#include <villagesql/abi/preview/sys_var.h>
#include <villagesql/abi/types.h>
#include <villagesql/detail/capability_base.h>
#include <villagesql/detail/capability_traits.h>
#include <villagesql/vsql/func_types.h>

namespace vsql::preview_sys_var {

// Type tag for SysVarDescriptor — matches vef_var_type_t values.
enum Type {
  BOOL = VEF_VAR_BOOL,
  INT = VEF_VAR_INT,
  DOUBLE = VEF_VAR_DOUBLE,
  STR = VEF_VAR_STR,
  ENUM = VEF_VAR_ENUM,
};

// Typed wrapper around vef_sys_var_change_t passed to on_change callbacks.
// Use var_name() to identify which variable changed when one callback handles
// multiple variables.
class SysVarChange {
 public:
  explicit SysVarChange(const vef_sys_var_change_t *c)
      : c_(c), v_(make_invalue(c)) {}

  std::string_view var_name() const { return c_->var_name; }

  bool is_bool() const { return c_->type == VEF_VAR_BOOL; }
  bool is_int() const { return c_->type == VEF_VAR_INT; }
  bool is_real() const { return c_->type == VEF_VAR_DOUBLE; }
  bool is_str() const { return c_->type == VEF_VAR_STR; }
  bool is_enum() const { return c_->type == VEF_VAR_ENUM; }

  IntArg as_int() const { return IntArg(&v_); }
  RealArg as_real() const { return RealArg(&v_); }
  StringArg as_str() const { return StringArg(&v_); }
  // The selected enum value, as a zero-based index into the variable's name
  // list (the order passed to make_enum). Valid only when is_enum().
  unsigned long as_enum() const { return c_->enum_val; }

 private:
  static vef_invalue_t make_invalue(const vef_sys_var_change_t *c) {
    vef_invalue_t v{};
    switch (c->type) {
      case VEF_VAR_BOOL:
        v.int_value = static_cast<long long>(c->bool_val);
        break;
      case VEF_VAR_INT:
        v.int_value = c->int_val;
        break;
      case VEF_VAR_DOUBLE:
        v.real_value = c->dbl_val;
        break;
      case VEF_VAR_STR:
        v.str_value = c->str_val;
        v.str_len = c->str_val ? strlen(c->str_val) : 0;
        break;
      case VEF_VAR_ENUM:
        v.int_value = static_cast<long long>(c->enum_val);
        break;
    }
    return v;
  }

  const vef_sys_var_change_t *c_;
  vef_invalue_t v_;
};

// Aggregate descriptor for a single system variable. Construct one with the
// type-specific factory functions declared below -- make_bool(), make_int(),
// make_double(), make_str() -- not by brace-init: the storage pointer and the
// default value live in an anonymous union whose first member is the bool pair,
// so a braced initializer list cannot reach the int, double or string members.
//
//   sv::make_int("threshold_ms", "Threshold in ms", &g_threshold, 1000, 0,
//                3600000)
//
// To register an on_change callback, chain .on_change<&fn>() onto the
// descriptor a factory returns:
//
//   sv::make_int("threshold_ms", "Threshold", &g_threshold, 1000, 0, 3600000)
//       .on_change<&my_on_change>()
//
// To keep the value from SQL users without SENSITIVE_VARIABLES_OBSERVER, such
// as for a password or an API token, chain .sensitive():
//
//   sv::make_str("api_token", "Token for the remote API", &g_api_token, "")
//       .sensitive()
//
// Read a sensitive variable with SysVarCapability::get(). See
// vef_sys_var_desc_t::sensitive for what MySQL does with it.
//
// The callback runs while the server holds its global system-variable lock, so
// it must stay short and non-blocking. Reading or writing another of this
// extension's variables through its storage pointer is safe and immediately
// visible to other sessions. Calling sys var get/set, running SQL, or waiting
// on a thread that does either deadlocks on that lock; do that work in a
// thread_worker instead. See vef_sys_var_on_change_func_t in
// villagesql/abi/preview/sys_var.h.
struct SysVarDescriptor {
  Type type;
  const char *name;
  const char *comment;
  union {
    struct {
      bool *value_ptr;
      bool def_val;
    } boolean;
    struct {
      long long *value_ptr;
      long long def_val;
      long long min_val;
      long long max_val;
    } integer;
    struct {
      double *value_ptr;
      double def_val;
      double min_val;
      double max_val;
    } dbl;
    struct {
      char **value_ptr;
      const char *def_val;
    } str;
    struct {
      unsigned long *value_ptr;
      unsigned long def_val;
      const char *const *names;
      uint32_t name_count;
    } enumeration;
  };
  vef_sys_var_on_change_func_t on_change_fn = nullptr;
  bool is_sensitive = false;

  template <void (*Fn)(SysVarChange)>
  constexpr SysVarDescriptor on_change() const {
    SysVarDescriptor copy = *this;
    copy.on_change_fn = [](const vef_sys_var_change_t *c) {
      Fn(SysVarChange(c));
    };
    return copy;
  }

  // Marks the variable SENSITIVE.
  constexpr SysVarDescriptor sensitive() const {
    SysVarDescriptor copy = *this;
    copy.is_sensitive = true;
    return copy;
  }
};

// SysVarCapability<N> holds N system variable descriptors and the pointer
// array the server reads during on_populate. Use make_capability() to
// construct one without specifying N explicitly.
//
// Usage:
//
//   static long long g_threshold = 1000;
//   static bool g_enabled = true;
//
//   namespace sv = vsql::preview_sys_var;
//
//   static auto g_sys_vars = sv::make_capability({
//       sv::make_bool("enabled", "Enable feature", &g_enabled, true),
//       sv::make_int("threshold_ms", "Threshold in ms", &g_threshold, 1000, 0,
//                    3600000)});
//
//   VEF_GENERATE_ENTRY_POINTS(
//       make_extension()
//           .func(...)
//           .with(g_sys_vars));
//
// The server populates the capability during registration and reads
// `descriptor_list` in the on_populate callback to register the variables
// with MySQL.
template <size_t N>
class SysVarCapability
    : public ::vsql::detail::CapabilityBase<SysVarCapability<N>> {
 public:
  explicit SysVarCapability(SysVarDescriptor const (&descs)[N]) {
    for (size_t i = 0; i < N; ++i) {
      descs_[i].name = descs[i].name;
      descs_[i].comment = descs[i].comment;
      descs_[i].type = static_cast<vef_var_type_t>(descs[i].type);
      descs_[i].on_change = descs[i].on_change_fn;
      descs_[i].sensitive = descs[i].is_sensitive;
      switch (descs[i].type) {
        case BOOL:
          descs_[i].boolean.value_ptr = descs[i].boolean.value_ptr;
          descs_[i].boolean.def_val = descs[i].boolean.def_val;
          break;
        case INT:
          descs_[i].integer.value_ptr = descs[i].integer.value_ptr;
          descs_[i].integer.def_val = descs[i].integer.def_val;
          descs_[i].integer.min_val = descs[i].integer.min_val;
          descs_[i].integer.max_val = descs[i].integer.max_val;
          break;
        case DOUBLE:
          descs_[i].dbl.value_ptr = descs[i].dbl.value_ptr;
          descs_[i].dbl.def_val = descs[i].dbl.def_val;
          descs_[i].dbl.min_val = descs[i].dbl.min_val;
          descs_[i].dbl.max_val = descs[i].dbl.max_val;
          break;
        case STR:
          descs_[i].str.value_ptr = descs[i].str.value_ptr;
          descs_[i].str.def_val = descs[i].str.def_val;
          break;
        case ENUM:
          descs_[i].enumeration.value_ptr = descs[i].enumeration.value_ptr;
          descs_[i].enumeration.def_val = descs[i].enumeration.def_val;
          descs_[i].enumeration.names = descs[i].enumeration.names;
          descs_[i].enumeration.name_count = descs[i].enumeration.name_count;
          break;
      }
      ptrs_[i] = &descs_[i];
    }
    descriptor_list.vars = ptrs_.data();
    descriptor_list.var_count = static_cast<uint32_t>(N);
  }

  // Get a system variable value, as a string whatever its declared type.
  //
  // For a STRING variable this is the only safe way to read one: the server
  // owns the buffer and frees it when the variable is updated, so reading the
  // storage pointer directly races with a concurrent SET. The value is copied
  // out under the server's lock. A variable of any other type can be read
  // straight from its storage global, which is a plain word.
  //
  // extension_name: extension name as registered (e.g. "vsql_my_ext")
  // var_name:       variable name without extension prefix (e.g. "threshold")
  // out:            on success, set to the current value as a string
  //
  // Returns false on success, true on error.
  bool get(const char *extension_name, const char *var_name,
           std::string &out) const {
    if (abi_ == nullptr || abi_->get == nullptr) return true;
    void *val = nullptr;
    size_t val_len = 0;
    if (abi_->get(extension_name, var_name, &val, &val_len)) return true;
    out.assign(static_cast<const char *>(val), val_len);
    free(val);
    return false;
  }

  // Set an INT system variable.
  //
  // Always write through set() rather than assigning the storage global: the
  // server applies the declared range, honours scope, and runs any on_change
  // callback. Only a read of a non-STRING variable may go straight to the
  // global.
  //
  // extension_name: extension name as registered (e.g. "vsql_my_ext")
  // var_name:       variable name without extension prefix (e.g. "threshold")
  // scope:          nullptr        → update running value only (not persisted)
  //                 "PERSIST"      → update running value AND persist
  //                 "PERSIST_ONLY" → persist only; running value unchanged
  //
  // Returns false on success, true on error.
  // Templated on the integral type so a literal 0 picks this overload rather
  // than being ambiguous with the const char * one below, which 0 also
  // converts to.
  template <typename T, typename = std::enable_if_t<std::is_integral_v<T>>>
  bool set(const char *extension_name, const char *var_name, const char *scope,
           T value) const {
    if (abi_ == nullptr || abi_->set_int == nullptr) return true;
    return abi_->set_int(extension_name, var_name, scope,
                         static_cast<long long>(value));
  }

  // Set a STRING, BOOL, DOUBLE or ENUM system variable. An ENUM is set by
  // name. An INT variable is set by the overload above; it cannot be set
  // from a string.
  bool set(const char *extension_name, const char *var_name, const char *scope,
           const char *value) const {
    if (abi_ == nullptr || abi_->set == nullptr) return true;
    return abi_->set(extension_name, var_name, scope, value);
  }

  // Convenience overload for a value the caller holds as a std::string.
  bool set(const char *extension_name, const char *var_name, const char *scope,
           const std::string &value) const {
    if (value.find('\0') != std::string::npos) return true;
    return set(extension_name, var_name, scope, value.c_str());
  }

  // Read by the server's on_populate callback. Public so CapabilityTraits
  // can return its address as capability_config.
  // TODO(villagesql-beta): rename `descriptor_list` to `cc` to match the
  // capability_config naming.
  vef_sys_var_descriptor_list_t descriptor_list{};

 private:
  template <typename Capability>
  friend struct ::vsql::detail::CapabilityTraits;

  const vef_preview_sys_var_t *abi_ = nullptr;

  std::array<vef_sys_var_desc_t, N> descs_;
  std::array<const vef_sys_var_desc_t *, N> ptrs_;
};

// Type-specific factory functions for SysVarDescriptor. Use these for
// clean brace-free construction inside make_capability():
//
//   sv::make_capability({
//       sv::make_bool  ("enabled",      "Enable feature",   &g_enabled, true),
//       sv::make_int   ("threshold_ms", "Threshold in ms",  &g_threshold, 1000,
//       0, 3600000), sv::make_double("ratio",        "Ratio",
//       &g_ratio,     1.0, 0.0, 10.0), sv::make_str   ("log_file",     "Log
//       file path",    &g_log_file,  "/tmp/myext.log"),
//   });
//
// TODO(villagesql-beta): add equivalent factories to status_var for
// consistency.
inline SysVarDescriptor make_bool(const char *name, const char *comment,
                                  bool *value_ptr, bool def_val) {
  SysVarDescriptor d;
  d.type = BOOL;
  d.name = name;
  d.comment = comment;
  d.boolean.value_ptr = value_ptr;
  d.boolean.def_val = def_val;
  return d;
}

inline SysVarDescriptor make_int(const char *name, const char *comment,
                                 long long *value_ptr, long long def_val,
                                 long long min_val, long long max_val) {
  SysVarDescriptor d;
  d.type = INT;
  d.name = name;
  d.comment = comment;
  d.integer.value_ptr = value_ptr;
  d.integer.def_val = def_val;
  d.integer.min_val = min_val;
  d.integer.max_val = max_val;
  return d;
}

inline SysVarDescriptor make_double(const char *name, const char *comment,
                                    double *value_ptr, double def_val,
                                    double min_val, double max_val) {
  SysVarDescriptor d;
  d.type = DOUBLE;
  d.name = name;
  d.comment = comment;
  d.dbl.value_ptr = value_ptr;
  d.dbl.def_val = def_val;
  d.dbl.min_val = min_val;
  d.dbl.max_val = max_val;
  return d;
}

// The server owns the storage a STR variable points at and frees the old buffer
// on SET, so dereferencing value_ptr races a concurrent SET. Read a string
// variable with SysVarCapability::get(), which asks the server under its lock
// and returns a copy. Scalars are written in place and can be read directly.
//
// TODO(villagesql-preview): give the capability a cached string accessor that
// primes from get() at load and refreshes from on_change, so the safe read is
// also the cheap one and extensions stop hand-rolling the same cache.
inline SysVarDescriptor make_str(const char *name, const char *comment,
                                 char **value_ptr, const char *def_val) {
  SysVarDescriptor d;
  d.type = STR;
  d.name = name;
  d.comment = comment;
  d.str.value_ptr = value_ptr;
  d.str.def_val = def_val;
  return d;
}

// Enum variable: the value is one of `names` (a fixed, ordered list), stored in
// `*value_ptr` as its zero-based index. Reads/writes as the name, so the server
// validates the value at SET time -- an unlisted name is rejected (unlike a
// free-form make_str). `def_val` is the default index. `names` and its strings
// must outlive the extension (typically a static array), as the server keeps a
// TYPELIB pointing at them; `name_count` excludes any trailing NULL.
//
//   static const char *const MODE_NAMES[] = {"off", "on", "sync"};
//   static unsigned long g_mode = 0;  // default "off"
//   sv::make_enum("mode", "Operating mode", &g_mode, MODE_NAMES, 3, 0)
inline SysVarDescriptor make_enum(const char *name, const char *comment,
                                  unsigned long *value_ptr,
                                  const char *const *names, uint32_t name_count,
                                  unsigned long def_val) {
  SysVarDescriptor d;
  d.type = ENUM;
  d.name = name;
  d.comment = comment;
  d.enumeration.value_ptr = value_ptr;
  d.enumeration.def_val = def_val;
  d.enumeration.names = names;
  d.enumeration.name_count = name_count;
  return d;
}

// Convenience overload deducing name_count from a static array:
//   static const char *const MODE_NAMES[] = {"off", "on", "sync"};
//   sv::make_enum("mode", "Operating mode", &g_mode, MODE_NAMES, 0)
template <size_t N>
inline SysVarDescriptor make_enum(const char *name, const char *comment,
                                  unsigned long *value_ptr,
                                  const char *const (&names)[N],
                                  unsigned long def_val) {
  return make_enum(name, comment, value_ptr, names, static_cast<uint32_t>(N),
                   def_val);
}

// Factory: deduces N from the array size.
//
//   namespace sv = vsql::preview_sys_var;
//   auto g_sv = sv::make_capability({
//       sv::make_int("threshold_ms", "Threshold", &g_threshold, 1000, 0,
//       3600000), sv::make_str("log_file",     "Log file",  &g_log_file,
//       "/tmp/myext.log"),
//   });
template <size_t N>
auto make_capability(SysVarDescriptor const (&descs)[N]) {
  return SysVarCapability<N>(descs);
}

}  // namespace vsql::preview_sys_var

#include <villagesql/preview/detail/sys_var_register.h>

#endif  // VILLAGESQL_PREVIEW_SYS_VAR_H
