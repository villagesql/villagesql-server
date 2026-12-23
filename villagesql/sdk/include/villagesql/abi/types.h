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

// =============================================================================
// VEF ABI HEADER — DO NOT WRITE CODE AGAINST THIS DIRECTLY
// =============================================================================
// This file defines the binary interface between the server and extension
// .so files. Extension authors should use the C++ API in
// <villagesql/vsql.h>, not these raw types. See villagesql/abi/README.md
// for details.
// =============================================================================

#ifndef VILLAGESQL_ABI_TYPES_H_
#define VILLAGESQL_ABI_TYPES_H_

#include <limits.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

// Protocol Versioning
//
// The protocol is incremented when the binary layout or function signatures of
// the ABI is changed.
//
// Each versioned struct contains the `protocol` as the first member.  Every
// new version of the struct will be a strict superset of the previous versions
// of the structure.  Therefore a binary or extension supporting an older
// version can understand that subset of the structure.
//
// During registration the mysqld binary will pass the highest protocol it
// supports (i.e.  the protocol it was built with) in `vef_register_arg`.  The
// extension can read and understand all fields up to the min(mysqld_protocol,
// extension_protocol)
//
// The returned `vef_registration` has the highest protocol it was built with.
// And has all the fields required by the min(mysqld_protocol,
// extension_protocol) version specified.
//
// Structs that are used as inline fields in another struct cannot be
// versioned. When new version of an inline field us needed, a new field will
// be added with the new type will be added to a new version of the containing
// struct.
//
// Extension Lifecycle
// ===================
//
//   ┌─────────────────────────────────────────────────────────────────────┐
//   │                        REGISTRATION FLOW                           │
//   └─────────────────────────────────────────────────────────────────────┘
//
//     ┌──────────┐                                    ┌──────────────────┐
//     │  mysqld  │                                    │  extension.so    │
//     └────┬─────┘                                    └────────┬─────────┘
//          │                                                   │
//          │  1. dlopen("extension.so")                        │
//          │──────────────────────────────────────────────────>│
//          │                                                   │
//          │  2. dlsym("vef_register")                         │
//          │──────────────────────────────────────────────────>│
//          │                                                   │
//          │  3. vef_register(&register_arg)                   │
//          │   ┌─────────────────────────────┐                 │
//          │   │ vef_register_arg_t:         │                 │
//          │   │   protocol (negotiation)    │                 │
//          │   │   mysql_version             │                 │
//          │   │   vef_version               │                 │
//          │   └─────────────────────────────┘                 │
//          │──────────────────────────────────────────────────>│
//          │                                                   │
//          │                     4. return vef_registration_t* │
//          │   ┌─────────────────────────────┐                 │
//          │   │ vef_registration_t:         │                 │
//          │   │   protocol                  │                 │
//          │   │   extension_name/version    │                 │
//          │   │   funcs[] -> vef_func_desc  │                 │
//          │   │   types[] -> vef_type_desc  │                 │
//          │   └─────────────────────────────┘                 │
//          │<──────────────────────────────────────────────────│
//          │                                                   │
//
//   ┌─────────────────────────────────────────────────────────────────────┐
//   │                      FUNCTION INVOCATION FLOW                       │
//   └─────────────────────────────────────────────────────────────────────┘
//
//     ┌──────────┐                                    ┌──────────────────┐
//     │  mysqld  │                                    │  extension.so    │
//     └────┬─────┘                                    └────────┬─────────┘
//          │                                                   │
//          │  SQL: SELECT my_func(col1, col2)                  │
//          │                                                   │
//          │  1. vef_prerun_func_t(ctx, args, result)          │
//          │   ┌─────────────────────────────┐                 │
//          │   │ vef_prerun_args_t:          │                 │
//          │   │   arg_count, arg_types      │                 │
//          │   │   const_args                │                 │
//          │   │                             │                 │
//          │   │ vef_prerun_result_t:        │                 │
//          │   │   user_data (set by callee) │                 │
//          │   │   result_buffer_size        │                 │
//          │   └─────────────────────────────┘                 │
//          │──────────────────────────────────────────────────>│
//          │                                                   │
//          │  2. vef_vdf_func_t(ctx, args, result)             │
//          │   ┌─────────────────────────────┐                 │
//          │   │ vef_vdf_args_t:             │                 │
//          │   │   user_data (from prerun)   │                 │
//          │   │   value_count               │                 │
//          │   │   values[] -> vef_invalue_t │                 │
//          │   └─────────────────────────────┘                 │
//          │──────────────────────────────────────────────────>│
//          │                  (repeated for each row)          │
//          │                                                   │
//          │                  3. writes result to result->buf  │
//          │   ┌─────────────────────────────┐                 │
//          │   │ vef_vdf_result_t:           │                 │
//          │   │   type = IS_VALUE/NULL/ERR  │                 │
//          │   │   actual_len                │                 │
//          │   │   buf (caller-provided)     │                 │
//          │   │   alt_buf (optional, callee │                 │
//          │   │     can return own pointer) │                 │
//          │   └─────────────────────────────┘                 │
//          │<─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─│
//          │                                                   │
//          │  4. vef_postrun_func_t(ctx, args, result)         │
//          │   ┌─────────────────────────────┐                 │
//          │   │ vef_postrun_args_t:         │                 │
//          │   │   user_data (for cleanup)   │                 │
//          │   └─────────────────────────────┘                 │
//          │──────────────────────────────────────────────────>│
//          │                                                   │
//
//   ┌─────────────────────────────────────────────────────────────────────┐
//   │                       UNREGISTRATION FLOW                           │
//   └─────────────────────────────────────────────────────────────────────┘
//
//     ┌──────────┐                                    ┌──────────────────┐
//     │  mysqld  │                                    │  extension.so    │
//     └────┬─────┘                                    └────────┬─────────┘
//          │                                                   │
//          │  1. vef_unregister(&unregister_arg, registration) │
//          │──────────────────────────────────────────────────>│
//          │                                                   │
//          │                       2. extension frees memory   │
//          │                          allocated in register    │
//          │                                                   │
//          │  3. dlclose("extension.so")                       │
//          │──────────────────────────────────────────────────>│
//          │                                                   │
//

typedef enum : unsigned int {
  VEF_PROTOCOL_0,  // Not used
  VEF_PROTOCOL_1,  // Stable as of v0.0.1. Deprecated: the server still
                   // accepts it, but new extensions should use the newest
                   // stable version.
  VEF_PROTOCOL_2,  // Unsupported. Was the unstable development version before
                   // being promoted to VEF_PROTOCOL_3. The server rejects
                   // extensions that declare this version.
  VEF_PROTOCOL_3,  // Stable as of v0.0.4. Deprecated: the server still
                   // accepts it, but new extensions should use the newest
                   // stable version. Adds:
                   // + Add deterministic VDF attribute.
                   // + Add encode/decode/compare/hash VDF name fields to
                   //   vef_type_desc_t.
                   // + Add int_to_params and resolve_params VDF name fields to
                   //   vef_type_desc_t.
                   // + Replace vef_vdf_args_t.values_v1 flat array with
                   //   vef_vdf_args_t.values pointer array (allows
                   //   vef_invalue_t to grow in future protocol versions).
                   // + Preview capability system: extensions declare named
                   //   capabilities they require in vef_registration_t;
                   //   the server populates their function pointers before
                   //   vef_register() returns.
                   //   (vef_required_capability_t, required_capabilities,
                   //   required_capability_count in vef_registration_t)
  VEF_PROTOCOL_4,  // Unsupported. Was the unstable development version before
                   // being promoted to VEF_PROTOCOL_5. The server rejects
                   // extensions that declare this version.
  VEF_PROTOCOL_5,  // Stable as of v0.0.8. Adds:
                   // + variable_length on vef_type_desc_t: a type whose
                   //   persisted size is decided per value, bounded by
                   //   max_persisted_length.
                   // + bind_and_check_types on vef_func_desc_t: an optional
                   //   hook that resolves a call's type parameters at
                   //   analysis time, in place of the built-in rules.
                   // + vef_postrun_result_t: postrun can report an error.
                   // + max_result_length on vef_func_desc_t: an extension may
                   //   declare the maximum length of a STRING or BINARY result
                   //   so the result column is sized to hold the full value
                   //   instead of the argument width (fixes materialization
                   //   truncation).
                   // + on_init / on_deinit on vef_registration_t: the server
                   //   calls the extension's load and unload hooks with its
                   //   capabilities populated, rather than the extension
                   //   running them itself inside vef_register/vef_unregister.
                   // + VEF_TYPE_BINARY: a parameter or result of raw bytes.
                   //   A STRING argument then arrives as utf8mb4 text,
                   //   converted from the caller's charset; a BINARY argument
                   //   arrives unconverted, and a BINARY result is labelled
                   //   binary rather than utf8mb4.
                   // + const_args on vef_prerun_args_t: prerun sees the
                   //   value of each constant argument, as the VDF will
                   //   receive it, so it can admit a NULL literal without
                   //   admitting every STRING.
                   // + from_binary_vdf_name on vef_type_desc_t: a type may
                   //   declare an encode from its binary form.
                   // + to_binary_vdf_name on vef_type_desc_t: a type may
                   //   declare a decode to its binary form.
  VEF_PROTOCOL_6,  // Under development, not stable. Adds:
                   // + collect_aggregate_vdf_name on vef_type_desc_t: a type
                   //   may name the aggregate VDF the server uses to collect
                   //   many rows into one value of the type (RETURNING ...
                   //   INTO an array variable).
                   // + binary_primary on vef_type_desc_t: a type may make its
                   //   binary form the primary form.
                   // + A VDF's STRING result that is not valid utf8mb4 fails
                   //   the statement; earlier protocols pass its bytes through.
                   // + token on vef_type_params_t: a number that identifies
                   //   the parameter values, so an extension can find what it
                   //   parsed from them without reading the strings again.
} vef_protocol_t;

// This is the protocol version of these headers: the version the server
// advertises and the SDK registers. A new protocol bumps only this value.
// Never use it as a feature check. Features should use the specific enum
// value of the version that added it.
#define VEF_PROTOCOL_CURRENT VEF_PROTOCOL_6

// The protocol of an entry that is still in development at the next release.
// It is the current dev protocol, so when the roll bumps VEF_PROTOCOL_CURRENT,
// such an entry moves to the next dev protocol instead of being released. The
// roll also leaves every entry checked with it out of the stable snapshot.
// Write `protocol >= VEF_PROTOCOL_UNRELEASED` for an unfinished entry, and the
// specific dev protocol (`protocol >= VEF_PROTOCOL_6`) for a ready one. Both
// checks are equal on a dev build. They differ only at the roll.
//
// This relies on there being one dev protocol at a time: a roll retires the
// old dev protocol, so any two binaries that load together at a dev protocol
// were built with the same value here.
#define VEF_PROTOCOL_UNRELEASED VEF_PROTOCOL_CURRENT

// =============================================================================
// PRACTICAL LIMITS
// =============================================================================
// A field or parameter's type is wide enough to carry any supported value with
// room to spare; its width is not a promise that the full range is usable. The
// supported range is the limit documented below. Exceeding a limit has defined
// behavior -- never undefined behavior:
//
// VEF_MAX_RESULT_LENGTH (16 MiB): the largest max_result_length, and the width
// of a materialized STRING/CUSTOM result column. A larger declared value is
// capped to it; a produced value wider than the column is truncated when
// materialized.
//
// VEF_MAX_ERROR_LEN (512 bytes): the size of error_msg buffers. A longer
// message is truncated to fit.
//
// VEF_MAX_TYPE_PARAMS_STRING_LEN (1024 bytes): the size of the int_to_params /
// resolve_params "k=v,..." strings. On overflow the required length is reported
// via actual_len and the caller retries with a larger buffer.
//
// VEF_MAX_TYPE_NAME_LEN (192 bytes): the size of the buffers a
// bind_and_check_types hook writes a custom type name into via
// out_arg_types. This is the server's identifier limit -- 64 characters in
// the utf8mb3 system charset. Follows the same overflow contract.
//
// A custom-type column's storage footprint is capped at 65532 bytes. A custom
// column is backed by a VARBINARY field, and the server's 65535-byte row budget
// also pays for that field's 2 length bytes and the row's null byte.
// persisted_length and max_persisted_length are both checked against the cap
// when the extension is installed: declaring more is rejected with an error
// naming the type, rather than failing later at CREATE TABLE. Staying under it
// does not guarantee a column fits -- the other columns draw on the same row
// budget, which only CREATE TABLE can weigh (ER_TOO_BIG_ROWSIZE).
//
// One bound is not a single numeric constant: function arity is limited to 8
// fixed parameters by the typed C++ builder (kMaxParams) unless varargs
// (VEF_PARAM_VARARGS) is used.
// =============================================================================

// TODO(villagesql-windows): consider making the ABI use fixed-width types. For
// now, we don't think this matters, but it may become an issue for Windows,
// which has different native lengths, especially if we support Windows+WASM.

// Maximum length of a materialized result column: utf8mb4 characters for a
// STRING result, bytes for a CUSTOM result. Equals the server's MAX_BLOB_WIDTH.
// See PRACTICAL LIMITS above.
#define VEF_MAX_RESULT_LENGTH 16777216

// Max length of error messages in caller-provided buffers.
#define VEF_MAX_ERROR_LEN 512

// NB - this file is in C so that it can more easily be used in languages other
// than C++.
//
// Open issues:
//   A) How do we handle encodings and collations?
//   B) Resizing the buffer can probably be done in a smarter way.
typedef struct {
  unsigned int major;
  unsigned int minor;
  unsigned int patch;

  // Owned by whoever owns this struct.
  const char *extra;
} vef_version_t;

// Context passed to all function calls (prerun, vdf, postrun)
//
typedef struct {
  // protocol version being used
  vef_protocol_t protocol;

  // We foresee adding logger or distributed trace information in this context
} vef_context_t;

// =============================================================================
// SLOTS
// =============================================================================
//
// A slot is one pointer field, appended to vef_register_arg_t or
// vef_registration_t like any other entry and guarded by a protocol check. It
// points to a feature's sub-struct, which starts with vef_slot_header_t.
//
// - A service slot is in vef_register_arg_t. The server fills it with the
//   feature's vtable, and the SDK hands that vtable to the extension's wrapper
//   at the end of a successful vef_register().
// - A request slot is in vef_registration_t. The extension fills it with what
//   it asks the server to act on at load (for example the variables it
//   declares), and the server undoes that at unload. nullptr means the
//   extension did not ask. After the header, the sub-struct holds
//   `uint32_t count` and `items`, an array of count pointers, one for each
//   instance the extension declares, so an extension can declare several. The
//   server acts on the items in order, and each item's address identifies that
//   instance in later calls.
//
// Slots follow the same protocol rule as every other field. The slot field is
// read only when the parent struct's protocol is at least the feature's slot
// protocol. The sub-struct is built together with its parent, so it has the
// parent's layout: a field appended to it later carries its own
// `protocol >= ...` comment, and is read only when the parent's protocol
// (vef_registration_t.protocol for a request, vef_register_arg_t.protocol for a
// service) is at least that.
//
// The header adds only a tag, which identifies the target of the pointer. A
// protocol number cannot do that, and a dev change can rewire a slot.

// Identifies a sub-struct. Each sub-struct type has its own value, assigned
// once and never reused. A dev extension built with a different SDK can
// disagree with the server about which sub-struct a slot points to, and a
// wiring bug can point a slot at the wrong one. Either then fails the check
// instead of being misread.
typedef enum : uint32_t {
  VEF_SLOT_TAG_NONE = 0,
  VEF_SLOT_TAG_PING_SERVICE = 1,
  VEF_SLOT_TAG_SESSION_VAR_SERVICE = 2,
  VEF_SLOT_TAG_SESSION_VAR_REQUEST = 3,

  // The highest tag. Move it when adding one. The dev ABI check then requires
  // the new tag to be listed in a layout list.
  VEF_SLOT_TAG_LAST = VEF_SLOT_TAG_SESSION_VAR_REQUEST,
} vef_slot_tag_t;

// The protocol that added each feature's slots, or VEF_PROTOCOL_UNRELEASED
// while the feature is unreleased. Promoting a feature changes only its line
// here. Its slot fields and the minimum protocol to use them follow it, so this
// list shows where every slot feature landed.
#define VEF_PING_SLOT_PROTOCOL VEF_PROTOCOL_UNRELEASED
#define VEF_SESSION_VAR_SLOT_PROTOCOL VEF_PROTOCOL_UNRELEASED

// First member of every sub-struct a slot points to.
typedef struct {
  vef_slot_tag_t tag;
} vef_slot_header_t;

// Sub-structs are defined in their feature headers.
struct vef_ping_service_t;
struct vef_session_var_service_t;
struct vef_session_var_request_t;

typedef struct {
  // protocol >= VEF_PROTOCOL_1
  vef_protocol_t protocol;

  vef_version_t mysql_version;
  vef_version_t vef_version;

  // Service slots. The server fills each one it supports. The memory they point
  // to is owned by the server and lives until the extension is unloaded.

  // protocol >= VEF_PING_SLOT_PROTOCOL
  const struct vef_ping_service_t *ping;

  // protocol >= VEF_SESSION_VAR_SLOT_PROTOCOL
  const struct vef_session_var_service_t *session_var;
} vef_register_arg_t;

typedef struct {
  // protocol >= VEF_PROTOCOL_1
  vef_protocol_t protocol;
} vef_unregister_arg_t;

// Type identifiers for VEF values (parameters and return types)
typedef enum : int {
  // Text, always utf8mb4.
  VEF_TYPE_STRING = 0,
  VEF_TYPE_REAL = 1,
  VEF_TYPE_INT = 2,
  VEF_TYPE_CUSTOM = 3,
  // protocol >= VEF_PROTOCOL_5
  // Raw bytes, never converted.
  VEF_TYPE_BINARY = 4

  // TODO(villagesql-production): Do we want to support DECIMAL?
} vef_type_id;

// Snapshot of vef_invalue_t as of VEF_PROTOCOL_1. Used as the element type of
// vef_vdf_args_t.values_v1 to preserve the correct stride when a v3+ extension
// is called by a v1 server. Do NOT add fields here.
typedef struct {
  vef_type_id type;
  bool is_null;

  union {
    struct {
      size_t str_len;
      const char *str_value;
    };
    struct {
      size_t bin_len;
      const unsigned char *bin_value;
    };
    double real_value;
    long long int_value;
  };
} vef_invalue_v1_t;

// Type parameters for a concrete type instantiation (e.g., dimension=1536).
// Keys are sorted alphabetically; values are in the same order so that
// keys[i] pairs with values[i]. count == 0 for non-parameterized or
// non-custom types.
typedef struct {
  unsigned int count;

  // protocol >= VEF_PROTOCOL_6
  // Identifies these parameters, so that an extension can keep what it parsed
  // from them (in whatever form suits its language) and find it again by
  // number instead of reading the strings on every call.
  //
  // 0 means there is no token: use keys and values. Otherwise, until the
  // server shuts down, two vef_type_params_t with the same token have the same
  // keys and values. Different tokens do not mean different parameters. A
  // token is never given a second meaning, also not across an uninstall and
  // install of the extension. Tokens are shared across all types and
  // extensions, so an extension does not see all of them. The server may stop
  // handing out tokens (and pass 0) once it has seen very many distinct
  // parameters.
  //
  // keys and values are always filled as well, token or not. The server does
  // not read the token in parameters the extension writes (the type_params of
  // vef_vdf_result_t), because an older extension leaves it unset there.
  //
  // This field occupies what was alignment padding before `keys`, so it does
  // not change the size of this struct or the offset of any field, in this
  // struct or in the structs that contain one. A server at a lower protocol
  // leaves these bytes unset: read the token only when the server's protocol
  // (vef_register_arg_t::protocol) is VEF_PROTOCOL_6 or later.
  unsigned int token;

  const char *const *keys;
  const char *const *values;
} vef_type_params_t;

// Server-supplied output channel for at-parse-time (fix_fields) inference of
// from_string parameters from a constant string literal. The SDK wrapper
// writes the canonical "k=v,k=v" form of the inferred params here when the
// extension's parameterized from_string transitions MaybeParams<P> from
// unknown to known during the call.
//
// Used only on the constant-string inference path. NULL on the normal
// row-time path; see vef_vdf_result_t::out_type_params.
//
// Overflow contract (snprintf-style): the wrapper always sets actual_len to
// the number of bytes that *would* have been written. If actual_len exceeds
// max_buf_len, overflow is true and the contents of buf are undefined; the
// caller should re-invoke with a heap-allocated buffer sized to
// actual_len + 1 and try again.
typedef struct {
  // INPUT: caller-supplied buffer for the canonical "k=v,k=v" params string.
  char *buf;
  // INPUT: capacity of buf in bytes.
  size_t max_buf_len;
  // OUTPUT: number of bytes that would have been written (no NUL). 0 means
  // no params were inferred (e.g., the extension's from_string did not call
  // p.set(), the call errored, or the type does not register
  // params_to_strings).
  size_t actual_len;
  // OUTPUT: true if actual_len > max_buf_len. When true, buf is not safe to
  // read; the caller should retry with a larger buffer.
  bool overflow;
} vef_inferred_type_params_t;

// Input value for VDF function arguments.
// The `type` field indicates which union member to read.
// Check `is_null` first - if true, the value is SQL NULL.
typedef struct {
  vef_type_id type;
  bool is_null;

  union {
    // For TYPE_STRING: human-readable text, in utf8mb4
    struct {
      size_t str_len;
      const char *str_value;
    };

    // For TYPE_CUSTOM: binary data (persisted format)
    struct {
      size_t bin_len;
      const unsigned char *bin_value;

      // protocol >= VEF_PROTOCOL_3
      // Read-only: the extension must not overwrite these parameters.
      // From VEF_PROTOCOL_6, type_params.token lets the extension cache what
      // it parses from them.
      vef_type_params_t type_params;
    };

    // protocol >= VEF_PROTOCOL_5
    // For TYPE_BINARY: raw bytes, exactly as the caller supplied them
    struct {
      size_t binary_len;
      const unsigned char *binary_value;
    };

    // For TYPE_REAL
    double real_value;

    // For TYPE_INT
    long long int_value;
  };
} vef_invalue_t;

typedef enum : int {
  // `buf` contains the serialized value
  VEF_RESULT_VALUE = 0,

  // The result value is NULL
  VEF_RESULT_NULL = 1,

  // The result is a row-level issue: execution continues, NULL is returned for
  // this row, and a warning is added to the statement's warning list.
  // Use for bad input data that should not abort the query.
  VEF_RESULT_WARNING = 2,

  // The result is a fatal error: statement execution is aborted immediately.
  // Use for corrupt stored data, programming errors, or other conditions that
  // make it unsafe to continue.
  VEF_RESULT_ERROR = 3,
} vef_return_value_type_t;

// Result from a VDF call
//
// For STRING return type: use str_buf/max_str_len/alt_str_buf; write utf8mb4
// For CUSTOM return type: use bin_buf/max_bin_len/alt_bin_buf
// For BINARY return type: use binary_buf/max_binary_len/alt_binary_buf
// For REAL return type: use real_value
// For INT return type: use int_value
typedef struct {
  // protocol >= VEF_PROTOCOL_1
  vef_return_value_type_t type;

  // The actual length of the result (set iff type is IS_VALUE for
  // STRING/CUSTOM/BINARY) If type is IS_BUF_TOO_SMALL, this indicates the
  // required buffer size. For REAL and INT types, this field is unused.
  size_t actual_len;

  // Caller-provided buffer for error message (size VEF_MAX_ERROR_LEN).
  // Write a null-terminated string here if type == IS_ERROR.
  char *error_msg;

  union {
    // For STRING type: caller-provided buffer for text result
    struct {
      // Buffer where the string result should be written
      char *str_buf;

      // Size of str_buf in bytes
      size_t max_str_len;

      // Callee can return a different pointer than str_buf, e.g., if it already
      // has the result in its memory and wants to avoid a copy. To do this,
      // set *alt_str_buf to point to the result. If *alt_str_buf is set:
      //   - str_buf is ignored (caller reads from *alt_str_buf instead)
      //   - actual_len must still be set
      // The callee retains ownership of the memory; the pointer must remain
      // valid until the next call (either the next row invocation or the
      // postrun hook). Set to NULL by caller before the call.
      //
      // NB: VDF's should not allocate on each call. You can use the user_data
      // field in the vef_prerun_result_t/vef_vdf_args_t/vef_postrun_args_t
      // to store memory across all rows if you need extra allocations.
      char **alt_str_buf;
    };

    // For CUSTOM type: caller-provided buffer for binary result
    struct {
      // Buffer where the binary result should be written
      unsigned char *bin_buf;

      // Size of bin_buf in bytes
      size_t max_bin_len;

      // Callee can return a different pointer than bin_buf. Same semantics
      // as alt_str_buf above.
      unsigned char **alt_bin_buf;

      // protocol >= VEF_PROTOCOL_3
      // Read-only: the extension must not overwrite these parameters.
      vef_type_params_t type_params;
    };

    // protocol >= VEF_PROTOCOL_5
    // For BINARY type: caller-provided buffer for raw bytes
    struct {
      // Buffer where the result bytes should be written
      unsigned char *binary_buf;

      // Size of binary_buf in bytes
      size_t max_binary_len;

      // Callee can return a different pointer than binary_buf. Same semantics
      // as alt_str_buf above.
      unsigned char **alt_binary_buf;
    };

    // For REAL return type
    double real_value;

    // For INT return type
    long long int_value;
  };

  // protocol >= VEF_PROTOCOL_3
  //
  // Optional out-channel for constant-string from_string inference at
  // fix_fields time. NULL on the normal row-time path. When non-NULL AND the
  // extension's parameterized from_string transitions MaybeParams<P> from
  // unknown to known, the SDK wrapper writes the inferred params as a
  // canonical "k=v,k=v" string via the type's registered params_to_strings
  // callback. See vef_inferred_type_params_t for the overflow contract.
  vef_inferred_type_params_t *out_type_params;
} vef_vdf_result_t;

// =============================================================================
// VDF - VillageSQL Defined Function (vef_vdf_func_t)
// =============================================================================
//
// Called for each row. This is the main function that performs the computation.
//
// Function execution order per statement:
//   1. vef_prerun_func_t  - (optional) called once before the first row
//   2. vef_vdf_func_t     - (required) called for each row
//   3. vef_postrun_func_t - (optional) called once after the last row
//
// Extension authors should not have to write prerun/postrun functions
// in most cases. For people familiar with MySQL UDF's, this might sound odd,
// but vef_func_desc_t supports passing information from the extension
// to the framework. This allows the framework to perform work like
// type-checking and buffer allocation without requiring an extra call.
// The C++ SDK allows extension authors to use these features without
// having to understand the low-level ABI defined here.

typedef struct {
  // user_data from prerun_result (NULL if no prerun was called)
  void *user_data;

  // Number of input values
  unsigned int value_count;

  // Check ctx->protocol to determine which union member to read.
  union {
    // protocol == VEF_PROTOCOL_1: flat array of value_count vef_invalue_v1_t.
    vef_invalue_v1_t *values_v1;

    // protocol >= VEF_PROTOCOL_3: array of value_count pointers to
    // vef_invalue_t. Using a pointer array decouples extensions from
    // vef_invalue_t's binary layout, allowing the struct to grow in future
    // protocol versions.
    vef_invalue_t **values;
  };
} vef_vdf_args_t;

typedef struct {
  vef_type_id id;

  // Only set if id == TYPE_CUSTOM
  // Just the type name, without the extension name; must refer to a type
  // defined in this extension.
  const char *custom_type;
} vef_type_t;

// Sentinel value for vef_signature_t::param_count indicating that the function
// accepts a variable number of arguments. When set, the framework skips
// argument count and type validation and delegates to the prerun function
// instead. `params` is NULL for varargs signatures.
#define VEF_PARAM_VARARGS UINT_MAX

typedef struct {
  unsigned int param_count;
  const vef_type_t *params;

  vef_type_t return_type;
} vef_signature_t;

typedef void (*vef_vdf_func_t)(vef_context_t *ctx, vef_vdf_args_t *args,
                               vef_vdf_result_t *result);

// =============================================================================
// Prerun Function (vef_prerun_func_t)
// =============================================================================
//
// Called once before the first row. Use this to:
//   - Allocate resources and store state in result->user_data
//   - Request a specific buffer size via result->result_buffer_size
//
// Memory lifetime: The caller owns all arrays in args (arg_types, const_args
// and the values it points to). The callee must copy any values it needs to
// retain before the function returns. The caller may overwrite or free this
// memory after the function returns.
//
// The user_data pointer allows the extension to maintain state across calls.
// Memory allocated in prerun should be freed in postrun. If prerun succeeds,
// postrun is called exactly once, even if the statement fails before the
// first row. If prerun reports an error, postrun is not called, so prerun
// must free anything it allocated before reporting the error.

typedef struct {
  // Number of arguments that will be passed to each vdf call
  unsigned int arg_count;

  // Type of each argument. Array has arg_count elements.
  vef_type_t *arg_types;

  // Deprecated: never filled, the server always passes NULL for both. These
  // fields exist only to preserve struct layout for v1 binary compatibility.
  // Read constant arguments from const_args.
  char **deprecated_const_values;
  size_t *deprecated_const_lengths;

  // protocol >= VEF_PROTOCOL_5
  // For each argument: its value if it is a constant, NULL otherwise. A
  // constant is an argument the server can evaluate before the first row,
  // such as a literal, an expression over literals or a prepared-statement
  // parameter; a subquery never is. Each value is what the VDF will receive
  // for that argument, so a NULL literal is a STRING with is_null set.
  // Array has arg_count elements.
  const vef_invalue_t **const_args;
} vef_prerun_args_t;

typedef struct {
  // Result type: IS_VALUE on success, IS_ERROR on failure
  vef_return_value_type_t type;

  // Caller-provided buffer for error message (size VEF_MAX_ERROR_LEN).
  // Write a null-terminated string here if type == IS_ERROR.
  char *error_msg;

  // Requested result buffer size (0 = use default from type)
  size_t result_buffer_size;

  // Extension-allocated state. Set this to pass data to vdf and postrun.
  // Caller initializes to NULL.
  void *user_data;
} vef_prerun_result_t;

typedef void (*vef_prerun_func_t)(vef_context_t *ctx, vef_prerun_args_t *args,
                                  vef_prerun_result_t *result);

// =============================================================================
// Postrun Function (vef_postrun_func_t)
// =============================================================================
//
// Called once after the last row. Use this to free any resources stored in
// args->user_data. It is also called for a VDF that has no prerun;
// args->user_data is then NULL.

typedef struct {
  // user_data from prerun_result (for cleanup)
  void *user_data;
} vef_postrun_args_t;

typedef struct {
  // protocol >= VEF_PROTOCOL_5

  // Result type: VEF_RESULT_VALUE on success, VEF_RESULT_ERROR on failure.
  // Postrun runs after the statement's outcome is decided, so an error does
  // not fail the statement. From v0.0.9 the server initializes this to
  // VEF_RESULT_VALUE and writes a reported error to its error log. v0.0.8
  // ignores it.
  vef_return_value_type_t type;

  // Caller-provided buffer for error message (size VEF_MAX_ERROR_LEN). Can be
  // nullptr: v0.0.8 negotiates protocol 5 without providing one. Check it
  // before writing.
  char *error_msg;
} vef_postrun_result_t;

typedef void (*vef_postrun_func_t)(vef_context_t *ctx, vef_postrun_args_t *args,
                                   vef_postrun_result_t *result);

// =============================================================================
// Bind-and-check-types Function (vef_bind_types_func_t)
// =============================================================================
//
// protocol >= VEF_PROTOCOL_5
//
// Optional hook called once at analysis time (fix_fields), before prerun, when
// the function is resolved. It lets the extension take full control of type
// parameter resolution for the call, bypassing the built-in type
// disambiguation rules.
//
// Use it when the parameter relationship between arguments and the return type
// is something the default rules cannot express, e.g.
//   vector_concat(vector(M), vector(N)) -> vector(M+N)
//
// The hook sees only declared argument types plus any constant argument values
// (the same view prerun gets); it must not depend on per-row data. It reports
// the return type's parameters as a canonical "k=v,k=v" string through
// out_return_params, following the vef_inferred_type_params_t overflow
// contract.

typedef struct {
  // Number of arguments to the call.
  unsigned int arg_count;

  // Declared type of each argument. Array has arg_count elements, each
  // non-nullptr.
  const vef_type_t **arg_types;

  // For each argument that is a constant STRING: its text bytes. nullptr for
  // every other argument, including a constant of a custom type.
  // In case of parametrized custom type, for which paramters are unknown,
  // bind_and_check_types can be used to provide parameters for this type,
  // based on the constant STRING.
  char **const_values;

  // Length of each constant value. Only valid where const_values[i] != NULL.
  // Array has arg_count elements.
  size_t *const_lengths;

  // For each argument: its resolved type parameters, in key/value
  // form.
  // In case the corresponding argument doesn't have parameters,
  // or is a non-custom argument, or is a non-parameterized custom type, or
  // is a custom type whose parameters are not yet known - then the
  // corresponding arg_params entry will have its count == 0.
  // Array has arg_count elements, each non-nullptr.
  const vef_type_params_t **arg_params;
} vef_bind_types_args_t;

typedef struct {
  // Result type: VEF_RESULT_VALUE on success, VEF_RESULT_ERROR to abort the
  // statement with error_msg.
  vef_return_value_type_t type;

  // Caller-provided buffer for error message (size VEF_MAX_ERROR_LEN).
  // Write a null-terminated string here if type == VEF_RESULT_ERROR.
  char *error_msg;

  // OUTPUT: the return type's parameters as a canonical "k=v,k=v" string.
  // The caller supplies buf/max_buf_len; the callee writes actual_len (and
  // sets overflow when the buffer is too small). actual_len == 0 means the
  // hook says nothing about the return type. Installing a hook disables the
  // built-in rule, so nothing fills in for it: leave it at 0 only when the
  // return type has no parameters to decide.
  vef_inferred_type_params_t *out_return_params;

  // OPTIONAL OUTPUT: per-argument type parameters, one entry per argument,
  // each following the same contract as out_return_params. The caller
  // supplies every entry's buf/max_buf_len; the hook writes the canonical
  // "k=v,k=v" params for any argument it wants to resolve and leaves
  // actual_len == 0 for the rest.
  //
  // This is how a hook resolves an argument the server could not, typically
  // a string literal written where a parameterized custom type is expected,
  // which has no sibling to borrow parameters from once a hook switches the
  // built-in propagation off. Arguments left at 0 keep whatever the server
  // worked out. nullptr when the server did not supply the array; when
  // non-nullptr, every one of its arg_count entries is non-nullptr.
  vef_inferred_type_params_t **out_arg_params;

  // OPTIONAL OUTPUT, varargs only: the custom type an argument should be
  // read as. buf carries the type name. Same struct and same overflow contract
  // as out_arg_params, but holding a name rather than "k=v,k=v", sized
  // VEF_MAX_TYPE_NAME_LEN. actual_len == 0 leaves the server's own inference
  // for that argument in place.
  //
  // A fixed-arity function has no use for this: its signature already says
  // what each argument must be, so the server supplies this array only for a
  // varargs call, where there is no signature to say so. A bare '[1,2,3]'
  // written among a varargs function's arguments is otherwise just a string,
  // because nothing declares that it should become a custom type.
  //
  // What it can do is narrower than the name suggests. An argument that
  // already carries a type (a column, or a nested VDF's result) is only
  // *checked* against the declared name, and the call is rejected if they
  // disagree; the hook cannot reinterpret such an argument. Naming a type is
  // effective only for an argument the server could not type at all, today a
  // string constant.
  // TODO(villagesql-general): revisit that last clause when #400 lands. An
  // explicitly typed literal will arrive already typed, so it moves into the
  // checked-only case above; the rule itself still holds.
  //
  // Declaring a name here makes out_arg_params[i] the sole source of that
  // argument's parameters, and the two travel together: parameters written
  // for an argument whose type is not named here abort the statement, because
  // a varargs call has no signature the type could come from and the argument
  // would otherwise stay untyped. The name must be a type registered by this
  // same extension; anything else aborts the statement. nullptr when the
  // server did not supply the array; when non-nullptr, every one of its
  // arg_count entries is non-nullptr.
  vef_inferred_type_params_t **out_arg_types;
} vef_bind_types_result_t;

typedef void (*vef_bind_types_func_t)(vef_context_t *ctx,
                                      vef_bind_types_args_t *args,
                                      vef_bind_types_result_t *result);

// =============================================================================
// Aggregate Functions
// =============================================================================
//
// When a VDF is registered as an aggregate (by setting both clear and
// accumulate), the main `vdf` function pointer changes role: instead of being
// called per row, it becomes the "result" function called once per group after
// all rows have been accumulated. It should read the final state from
// args->user_data and write the group's output value.

// Reset aggregate state for a new group.
// Called once at the start of each group. The extension should reset any
// accumulator state stored in args->user_data.
typedef void (*vef_vdf_clear_func_t)(vef_context_t *ctx, vef_vdf_args_t *args);

// Accumulate one row into the aggregate.
// Called once per row within a group. The extension reads values from args
// and updates its accumulator in args->user_data. If an error occurs during
// accumulation, write the message to result->error_msg and set
// result->type = VEF_RESULT_ERROR.
typedef void (*vef_vdf_accumulate_func_t)(vef_context_t *ctx,
                                          vef_vdf_args_t *args,
                                          vef_vdf_result_t *result);

// =============================================================================
// Function and Type Descriptors
// =============================================================================

typedef struct {
  // protocol >= VEF_PROTOCOL_1
  vef_protocol_t protocol;

  // Encoded using UTF-8
  const char *name;

  vef_signature_t *signature;

  // Main function pointer. For scalar VDFs this is called once per row. For
  // aggregates (clear and accumulate both set), this becomes the result
  // function, called once per group to produce the final output value.
  vef_vdf_func_t vdf;

  // Optional functions (called once per statement execution)
  vef_prerun_func_t prerun;
  vef_postrun_func_t postrun;

  // Minimum buffer size requested for string results (0 = use default)
  size_t buffer_size;

  // protocol >= VEF_PROTOCOL_3
  // If true, the function always returns the same result for the same inputs
  // and has no side effects. The optimizer may use this to cache results.
  bool deterministic;

  // OPTIONAL: Set both to non-NULL to make this function an aggregate.
  //
  // Aggregate VDFs use three callbacks:
  //   1. clear       – resets accumulator state at the start of each group
  //   2. accumulate  – called once per row to fold it into the accumulator
  //   3. vdf (above) – becomes the "result" function, called once per group
  //                    after all rows have been accumulated; it reads the
  //                    final accumulator state and writes the output value
  //
  // State is managed via user_data in vef_vdf_args_t, typically allocated in
  // prerun and freed in postrun.
  //
  // It is an error to set exactly one of these; both must be present or absent.
  vef_vdf_clear_func_t clear;
  vef_vdf_accumulate_func_t accumulate;

  // protocol >= VEF_PROTOCOL_5
  // Declared maximum length of this function's STRING or BINARY result: in
  // characters for STRING (the result is utf8mb4; for ASCII/JSON output one
  // character is one byte), in bytes for BINARY.
  // The server uses it to size the result column so a materialized result
  // (temp tables for GROUP BY/DISTINCT, CREATE TABLE ... SELECT, UNION) is not
  // truncated at the argument width. 0 = fall back to the argument width (like
  // a classic UDF that leaves initid->max_length unset, in which case a large
  // result truncates when materialized). Not allowed for other return types.
  // Capped at VEF_MAX_RESULT_LENGTH (see PRACTICAL LIMITS).
  //
  // Distinct from buffer_size, which is only the initial row-time output buffer
  // (it grows on demand); this bounds the column the result is stored into.
  size_t max_result_length;

  // protocol >= VEF_PROTOCOL_5
  // OPTIONAL: author-supplied type binding/checking hook. When non-nullptr, the
  // server calls it at fix_fields time to validate argument type parameters
  // and compute the return type's parameters, bypassing the built-in
  // disambiguation rules. See vef_bind_types_func_t.
  vef_bind_types_func_t bind_and_check_types;
} vef_func_desc_t;

// =============================================================================
// Type Function Signatures (for custom types)
// =============================================================================
//
// These signatures match TypeDescriptor in type_descriptor.h

// Encode: Convert string representation to internal binary representation
// Parameters:
//   buffer      - Output buffer for binary data
//   buffer_size - Size of output buffer
//   from        - Input string data
//   from_len    - Length of input string
//   length      - Output: actual bytes written, or SIZE_MAX to return SQL NULL
// Returns: false on success, true on error
typedef bool (*vef_encode_func_t)(unsigned char *buffer, size_t buffer_size,
                                  const char *from, size_t from_len,
                                  size_t *length);

// Decode: Convert internal binary representation to string representation
// Parameters:
//   buffer      - Input binary data
//   buffer_size - Size of input data
//   to          - Output string buffer
//   to_size     - Size of output buffer
//   to_length   - Output: actual characters written
// Returns: false on success, true on error
typedef bool (*vef_decode_func_t)(const unsigned char *buffer,
                                  size_t buffer_size, char *to, size_t to_size,
                                  size_t *to_length);

// Compare: Compare two values in binary representation
// Parameters:
//   data1, len1 - First value
//   data2, len2 - Second value
// Returns: <0 if data1 < data2, 0 if equal, >0 if data1 > data2
typedef int (*vef_compare_func_t)(const unsigned char *data1, size_t len1,
                                  const unsigned char *data2, size_t len2);

// Hash: Compute hash of a value in binary representation
// Parameters:
//   data, len - Value to hash
// Returns: hash value
typedef size_t (*vef_hash_func_t)(const unsigned char *data, size_t len);

// Maximum length of the serialized "key=value,key=value,..." string used
// by int_to_params and resolve_params VDFs.
#define VEF_MAX_TYPE_PARAMS_STRING_LEN 1024

// Maximum length in bytes of a custom type name written back through
// vef_bind_types_result_t::out_arg_types. A type name is a MySQL identifier,
// so it is at most 64 characters in the utf8mb3 system charset -- this is the
// server's NAME_LEN (NAME_CHAR_LEN * SYSTEM_CHARSET_MBMAXLEN), restated here
// because this header must stand alone for extensions. No terminating NUL is
// written; actual_len gives the length.
//
// Only the server reads this, to size the buffers it hands the hook; an
// extension sees the capacity at runtime as max_buf_len. Raising it later is
// therefore not an ABI change -- extensions built against an older SDK keep
// working and simply get more room.
#define VEF_MAX_TYPE_NAME_LEN 192

typedef struct {
  // protocol >= VEF_PROTOCOL_1
  vef_protocol_t protocol;

  // Encoded using UTF-8
  const char *name;

  // Expected size for fixed-length binary storage. While the encode
  // function may return a smaller length (e.g., 0 to indicate error),
  // this defines the standard persisted footprint for the type.
  int64_t persisted_length;

  // Maximum size of the string representation (for decode output buffer)
  int64_t max_decode_buffer_length;

  // REQUIRED
  vef_encode_func_t encode_func;
  vef_decode_func_t decode_func;
  vef_compare_func_t compare_func;

  // OPTIONAL (NULL if not provided)
  vef_hash_func_t hash_func;

  // protocol >= VEF_PROTOCOL_3

  // OPTIONAL: Names of VDFs (from this extension's funcs[]) to use as
  // encode/decode/compare/hash implementations. When set, the named VDF is
  // used instead of the corresponding _func pointer above; exactly one of the
  // two must be set for required operations (encode, decode, compare). The
  // named VDF must have the matching signature:
  //   encode_vdf_name: (STRING) -> CUSTOM(this type)
  //   decode_vdf_name: (CUSTOM(this type)) -> STRING
  //   compare_vdf_name: (CUSTOM(this type), CUSTOM(this type)) -> INT
  //   hash_vdf_name: (CUSTOM(this type)) -> INT
  // The named VDFs are also registered as callable SQL functions.
  const char *encode_vdf_name;
  const char *decode_vdf_name;
  const char *compare_vdf_name;
  const char *hash_vdf_name;  // OPTIONAL (like hash_func)

  // OPTIONAL: Names of VDFs (from this extension's funcs[]) to use as
  // int_to_params/resolve_params implementations. The SDK provides wrapper
  // templates (IntToParamsWrapper, ResolveParamsWrapper) so extension authors
  // write against a clean std::map-based C++ API and the SDK generates
  // VDF-compatible wrappers that handle serialization.
  // The named VDFs must have the matching signature:
  //   int_to_params_vdf_name: (INT) -> STRING
  //   resolve_params_vdf_name: (STRING) -> STRING
  // ALTER EXTENSION calls the target version's resolve_params before that
  // version is loaded: on_init has not run and no capabilities or services
  // are available. resolve_params must depend only on its input.
  const char *int_to_params_vdf_name;
  const char *resolve_params_vdf_name;

  // OPTIONAL: Name of a VDF (from this extension's funcs[]) that produces the
  // text form of the intrinsic default value for this type. The server runs
  // the type's encode function (from_string) on it to produce the binary
  // default. The named VDF must have signature () -> STRING. The server
  // supplies the resolved type parameters separately (see vef_type_params_t),
  // so a variable-size type reads its length from there. Mutually exclusive
  // with intrinsic_default_str (see below). NULL means the type has no
  // intrinsic default.
  const char *intrinsic_default_vdf_name;

  // OPTIONAL: A string literal to encode as the intrinsic default value.
  // The server runs the type's encode function on this string to produce the
  // binary default. Mutually exclusive with intrinsic_default_vdf_name. Setting
  // both is rejected at registration (INSTALL EXTENSION fails). NULL means
  // no string default is provided; the server falls back to encode("").
  // Only used when protocol >= VEF_PROTOCOL_3.
  const char *intrinsic_default_str;

  // Upper bound on persisted_length across all valid parameterizations of
  // this type. Required for parameterized types; ignored for non-parameterized
  // types (where persisted_length already gives the answer). Placed at the
  // end of the struct so that adding it does not shift earlier offsets,
  // preserving binary compatibility for v1 extensions.
  //
  // Used only on the fix_fields-time constant-string inference path: the
  // server doesn't yet know the parameters (those are about to be inferred),
  // so it cannot consult resolve_params to size the encode buffer. It
  // allocates max_persisted_length bytes, runs from_string with
  // MaybeParams<P> unknown, then trims the result to actual_len.
  //
  // Example: for SVECTOR with max dimension 3072, this is
  //   sizeof(vef_storage_ref_t) + 3072 * sizeof(float).
  int64_t max_persisted_length;

  // protocol >= VEF_PROTOCOL_5

  // Marks the type as variable-length: its persisted size is decided per value
  // (e.g. a a typed array) rather than being a single fixed
  // footprint. Set via the builder's variable_length_type(); variable-length
  // types must also declare max_persisted_length as the upper bound on the
  // backing field. When true, persisted_length is not a fixed footprint (it is
  // either left unset or resolved per-instantiation by resolve_params).
  //
  // Read only when protocol >= VEF_PROTOCOL_5.
  bool variable_length;

  // OPTIONAL: Name of a VDF (from this extension's funcs[]) that encodes the
  // type from its binary form rather than its text form. The named VDF must
  // have signature (BINARY) -> CUSTOM(this type) and is also registered as a
  // callable SQL function. The server encodes a hex or bit literal with it
  // rather than with the encode from text. Any other value is text, also in
  // the binary charset, and goes to the encode from text. NULL means the type
  // has no binary form, and a hex or bit literal is an error. A type of an
  // extension built against a protocol before VEF_PROTOCOL_5 gives a value in
  // the binary charset, a hex or bit literal included, to its encode from
  // text, as its bytes.
  //
  // Read only when protocol >= VEF_PROTOCOL_5.
  const char *from_binary_vdf_name;

  // OPTIONAL: Name of a VDF (from this extension's funcs[]) that decodes the
  // type to its binary form rather than its text form, the inverse of
  // from_binary_vdf_name. The named VDF must have signature
  // (CUSTOM(this type)) -> BINARY and is also registered as a callable SQL
  // function. NULL means the type has no decode to its binary form. The
  // binary form is the same on every platform: the type defines the byte
  // order of its multi-byte numbers, such as little-endian.
  //
  // Read only when protocol >= VEF_PROTOCOL_5.
  const char *to_binary_vdf_name;

  // OPTIONAL: Name of an aggregate VDF (from this extension's funcs[]) that
  // collects one value per row into a single value of this type. The server
  // uses it for DML ... RETURNING a, b INTO v1, v2 when v1/v2 are variables of
  // this type: per RETURNING column it runs the aggregate's clear once, its
  // accumulate once per returned row (argument = that column's value) and its
  // result once at the end, with the result typed as the target variable
  // (its resolved type parameters), then assigns the result to the variable.
  // The named VDF must be an aggregate with exactly one argument that returns
  // CUSTOM(this type). NULL means the type cannot be a multi-row INTO target.
  //
  // Read only when protocol >= VEF_PROTOCOL_6. Appended after
  // to_binary_vdf_name so earlier offsets are unchanged.
  const char *collect_aggregate_vdf_name;

  // OPTIONAL: Makes the type's binary form its primary form, as for MySQL's
  // VECTOR. A value of the type is returned to clients in its binary form,
  // labelled binary, and must fit in max_decode_buffer_length bytes; to_string
  // still gives the text form. A string in the binary charset (a parameter
  // bound as bytes, a _binary string, a VARBINARY column) is read as the binary
  // form. A string in any other charset is an error: text goes in only through
  // TYPE::from_string(). A type that sets it must also name
  // from_binary_vdf_name and to_binary_vdf_name. false keeps the text form
  // primary.
  //
  // The choice is permanent for the type: ALTER EXTENSION ... VERSION refuses a
  // version that turns binary_primary on or off for a type it keeps, since it
  // would change what existing clients and dumps mean for the type's values.
  //
  // Read only when protocol >= VEF_PROTOCOL_6. Appended after
  // collect_aggregate_vdf_name so earlier offsets are unchanged.
  bool binary_primary;
} vef_type_desc_t;

// Forward declaration so vef_required_capability_t can reference it.
typedef struct vef_registration_t vef_registration_t;

// Extension-side hooks the server calls at load and unload. See on_init /
// on_deinit in vef_registration_t.
typedef void (*vef_extension_init_func_t)(void);
typedef void (*vef_extension_deinit_func_t)(void);

// A single capability request in vef_registration_t.required_capabilities.
// The extension sets name, vtable_dest, vtable_hash, and (if the capability
// has a capability_config) capability_config_hash.  If the capability is
// registered and the server has a matching (vtable_hash,
// capability_config_hash) entry, the server writes the vtable pointer
// directly to *vtable_dest before vef_register returns.
typedef struct {
  // Capability name, e.g. "vsql::preview::ping". Must remain valid for the
  // lifetime of the extension (use a string literal).
  const char *name;

  // Hashes appear first so a memory dump of this struct shows the ABI
  // identity up front -- useful when diagnosing capability load failures
  // from a core file.
  //
  // Version tag for the ABI struct type ("ver-1", "ver-2", ...).  The
  // server's capability registry holds one or more (vtable, version)
  // entries per capability name; the server picks the entry whose
  // version matches this field, allowing a single capability to ship
  // multiple ABI versions simultaneously.  Must point to a string
  // literal (or otherwise static-lifetime storage).
  const char *vtable_hash;

  // Address of the abi-pointer slot inside the extension's capability
  // wrapper. The server writes the vtable pointer here on success. Must
  // remain valid for the lifetime of the extension.
  void **vtable_dest;

  // Version tag for the capability_config struct type pointed to by
  // capability_config, same form as vtable_hash.  NULL when
  // capability_config is NULL (capability has no config).  Same matching
  // semantics as vtable_hash.
  const char *capability_config_hash;
  // Optional. Capability-specific configuration supplied by the extension
  // to the server.  Its type is capability-specific (see
  // capability_config_hash above) and is the C ABI struct that the matching
  // server-side capability knows how to read.  NULL for capabilities that
  // do not need it. Must remain valid for the lifetime of the extension.
  const void *capability_config;
} vef_required_capability_t;

typedef struct vef_registration_t {
  // protocol >= VEF_PROTOCOL_1
  vef_protocol_t protocol;

  // If the register call failed, provide a useful debugging message.
  char *error_msg;

  // Deprecated: extension name and version are now sourced from the VEB
  // manifest. These fields exist only to preserve struct layout for v1
  // binary compatibility. New extensions set them to nullptr.
  const char *deprecated_extension_version;
  vef_version_t sdk_version;
  const char *deprecated_extension_name;

  unsigned int func_count;
  vef_func_desc_t **funcs;

  unsigned int type_count;
  vef_type_desc_t **types;

  // protocol >= VEF_PROTOCOL_3
  // Preview capabilities required by this extension. Each entry names a
  // capability the extension needs (e.g. "vsql::ping"). The server populates
  // the capability struct pointed to by each entry before vef_register()
  // returns. If a capability is unavailable or there is an ABI struct
  // mismatch, loading the extension fails with an error.
  unsigned int required_capability_count;
  const vef_required_capability_t *required_capabilities;

  // protocol >= VEF_PROTOCOL_5

  // Extension-side load / unload hooks, set from the builder's on_init() and
  // on_deinit(). The server calls on_init after every required capability has
  // been populated and on_deinit before depopulating them, so both run with
  // the extension's capabilities live and its system variables registered.
  // Neither runs for a registration the server rejects. NULL when the
  // extension declares no hook. The two are a pair: the server rejects a
  // registration that sets one without the other.
  //
  // Read only when protocol >= VEF_PROTOCOL_5.
  vef_extension_init_func_t on_init;
  vef_extension_deinit_func_t on_deinit;

  // Request slots. The extension fills each one it uses and leaves the others
  // nullptr. The memory they point to is owned by the extension and lives until
  // vef_unregister() returns.

  // protocol >= VEF_SESSION_VAR_SLOT_PROTOCOL
  const struct vef_session_var_request_t *session_var;
} vef_registration_t;

// The returned objects can be freed when the registration is passed to the
// unregister function.
typedef vef_registration_t *(*vef_register_func_t)(
    vef_register_arg_t *const arg);

typedef void (*vef_unregister_func_t)(vef_unregister_arg_t *const arg,
                                      vef_registration_t *registration);

// Expected export names for extension entry points
#define VEF_REGISTER_FUNC_NAME "vef_register"
#define VEF_UNREGISTER_FUNC_NAME "vef_unregister"

#endif  // VILLAGESQL_ABI_TYPES_H_
