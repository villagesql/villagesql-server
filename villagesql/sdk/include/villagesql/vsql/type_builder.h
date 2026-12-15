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

#ifndef VILLAGESQL_VSQL_TYPE_BUILDER_H
#define VILLAGESQL_VSQL_TYPE_BUILDER_H

// Object-based type builder for the ::vsql API.
//
// Usage (non-parameterized type):
//
//   // One declaration per type — serves as the Non-Type Template Parameter
//   // (NTTP) for auto-naming.
//   static constexpr const char kMyTypeName[] = "MYTYPE";
//
//   constexpr auto MYTYPE = vsql::make_type<kMyTypeName>()
//       .persisted_length(16)
//       .max_decode_buffer_length(64)
//       .from_string<&my_from_string>()
//       .to_string<&my_to_string>()
//       .compare<&my_compare>()
//       .hash<&my_hash>()    // optional
//       .build();
//
// Usage (parameterized type, e.g. TVECTOR(N)):
//
//   struct TVectorParams {
//     int64_t dimension;
//     static TVectorParams parse(const std::map<std::string,std::string>&);
//     static void to_strings(const TVectorParams&,
//                            std::map<std::string,std::string>&);
//   };
//   static constexpr const char kTVectorTypeName[] = "TVECTOR";
//
//   constexpr auto TVECTOR = vsql::make_type<kTVectorTypeName>()
//       .max_persisted_length(/* upper bound across all valid params */)
//       .params<TVectorParams>()
//       .int_to_params<&my_int_to_params_fn>()
//       .resolve_params<&my_resolve_params_fn>()
//       .from_string<&my_from_string_fn>()
//       .to_string<&my_to_string_fn>()
//       .compare<&my_compare_fn>()
//       .build();
//
// VDF names are auto-generated from the type name at compile time:
//   .from_string<&fn>()      ->  VDF name "MYTYPE::from_string"  (SQL-callable)
//   .from_binary<&fn>()      ->  VDF name "MYTYPE::from_binary"  (SQL-callable)
//   .to_string<&fn>()        ->  VDF name "MYTYPE::to_string"    (SQL-callable)
//   .to_binary<&fn>()        ->  VDF name "MYTYPE::to_binary"    (SQL-callable)
//   .compare<&fn>()          ->  VDF name "MYTYPE::compare"      (SQL-callable)
//   .hash<&fn>()             ->  VDF name "MYTYPE::hash"         (SQL-callable)
//   .int_to_params<&fn>()    ->  VDF name "MYTYPE::int_to_params"
//   .resolve_params<&fn>()   ->  VDF name "MYTYPE::resolve_params"
//
// Two types sharing the same function pointer still get independent VDF name
// buffers because the kMyTypeName pointer value differs per type.
//
// The resulting TypeObject converts implicitly to const char* so it can be
// passed directly to .returns() and .param(TYPE) on FuncBuilder:
//
//   make_func<&add_impl>("add")
//       .returns(MYTYPE).param(MYTYPE).param(MYTYPE).build()
//
// Pass TypeObject to ExtensionBuilder::type() to register the type and any
// embedded SQL-callable VDFs in one step:
//
//   make_extension()
//       .type(MYTYPE)   // registers type + all embedded VDFs
//       .func(...)
//
// intrinsic_default VDFs must be registered separately with
// make_intrinsic_default(). Reference them by name with
// .intrinsic_default_vdf("vdf_name") on the TypeBuilder.

#include <cstdint>
#include <tuple>
#include <type_traits>

#include <villagesql/detail/type_builder.h>
#include <villagesql/vsql/func_builder.h>

namespace vsql {

namespace detail {

// True when P declares exactly one P::parse and exactly one P::to_strings,
// the static functions .params<P>() requires. An overloaded name has no
// single address, so it makes this false too.
template <typename P, typename = void>
struct has_params_functions : std::false_type {};
template <typename P>
struct has_params_functions<
    P, std::void_t<decltype(&P::parse), decltype(&P::to_strings)>>
    : std::true_type {};

// Always false, but depends on V, so a static_assert on it fires only when
// the template using it is instantiated.
template <auto V>
inline constexpr bool always_false_value = false;

// True when A and B are the same function. Function pointers of different
// types cannot be compared with ==, so compare only when the types match.
template <auto A, auto B>
constexpr bool same_function() {
  if constexpr (std::is_same_v<decltype(A), decltype(B)>) {
    return A == B;
  } else {
    return false;
  }
}

}  // namespace detail

// =============================================================================
// TypeObject — the built type, usable as a type reference
// =============================================================================
//
// EmbeddedFuncsTuple holds SQL-callable VDFs (from_string/from_binary/
// to_string/to_binary/compare/hash/int_to_params/resolve_params) that are
// automatically registered alongside the type when passed to
// ExtensionBuilder::type(). These are produced by the template methods on
// TypeBuilder.

template <typename EmbeddedFuncsTuple = std::tuple<>>
struct TypeObject {
  villagesql::type_builder::TypeDescriptor descriptor;
  EmbeddedFuncsTuple embedded_funcs;
  // Init fns bound to TypeParamsCache<P> at extension registration. Set by
  // .params<P>(); read by the registration loop in
  // detail/vef_register.h.
  void (*params_init_fn)() = nullptr;
  void (*params_to_strings_init_fn)() = nullptr;

  // Converts to the SQL type name string for use in .returns() and
  // .param(TYPE).
  constexpr operator const char *() const { return descriptor.vef_desc.name; }

  constexpr const char *name() const { return descriptor.vef_desc.name; }
};

// =============================================================================
// TypeBuilder
// =============================================================================

template <bool HasFromString = false, bool HasToString = false,
          bool HasCompare = false, typename ParamsType = void,
          bool HasIntToParams = false, bool HasResolveParams = false,
          bool HasMaxPersistedLength = false, bool HasVariableLength = false,
          bool HasPersistedLength = false, bool HasIntrinsicDefaultStr = false,
          bool HasIntrinsicDefaultVdf = false, typename EFT = std::tuple<>,
          const char *Name = nullptr>
class TypeBuilder {
 public:
  constexpr auto persisted_length(int64_t len) const {
    detail::TypeBuilderState s = state_;
    s.desc.vef_desc.persisted_length = len;
    return TypeBuilder<HasFromString, HasToString, HasCompare, ParamsType,
                       HasIntToParams, HasResolveParams, HasMaxPersistedLength,
                       HasVariableLength, /*HasPersistedLength=*/true,
                       HasIntrinsicDefaultStr, HasIntrinsicDefaultVdf, EFT,
                       Name>{s, embedded_funcs_};
  }

  constexpr TypeBuilder &max_decode_buffer_length(int64_t len) {
    state_.desc.vef_desc.max_decode_buffer_length = len;
    return *this;
  }

  // Marks the type as variable-length: its persisted size is decided per value
  // (like a typed array) instead of being a single fixed
  // footprint.
  // Variable-length types must declare max_persisted_length() as the upper
  // bound on the backing field. variable-length is a VEF_PROTOCOL_5 feature, so
  // this raises the type's required protocol to VEF_PROTOCOL_5 (the server only
  // reads the variable_length flag at protocol >= 5). require_atleast_min()
  // keeps the bump monotonic, so later v3-level setters cannot lower it back.
  constexpr auto variable_length_type() const {
    detail::TypeBuilderState s = state_;
    s.desc.vef_desc.variable_length = true;
    require_atleast_min(s.desc.vef_desc.protocol, VEF_PROTOCOL_5);
    return TypeBuilder<HasFromString, HasToString, HasCompare, ParamsType,
                       HasIntToParams, HasResolveParams, HasMaxPersistedLength,
                       /*HasVariableLength=*/true, HasPersistedLength,
                       HasIntrinsicDefaultStr, HasIntrinsicDefaultVdf, EFT,
                       Name>{s, embedded_funcs_};
  }

  // Names the aggregate VDF (registered by this extension with .func()) that
  // collects one value per row into a single value of this type. The server
  // uses it for DML ... RETURNING ... INTO a variable of this type (see
  // vef_type_desc_t::collect_aggregate_vdf_name for the call sequence and the
  // required signature). collect_aggregate is a VEF_PROTOCOL_6 feature, so
  // this raises the type's required protocol to VEF_PROTOCOL_6.
  constexpr auto collect_aggregate(const char *agg_vdf_name) const {
    detail::TypeBuilderState s = state_;
    s.desc.vef_desc.collect_aggregate_vdf_name = agg_vdf_name;
    require_atleast_min(s.desc.vef_desc.protocol, VEF_PROTOCOL_6);
    return TypeBuilder<HasFromString, HasToString, HasCompare, ParamsType,
                       HasIntToParams, HasResolveParams, HasMaxPersistedLength,
                       HasVariableLength, HasPersistedLength,
                       HasIntrinsicDefaultStr, HasIntrinsicDefaultVdf, EFT,
                       Name>{s, embedded_funcs_};
  }

  // Makes the type's binary form its primary form, as for MySQL's VECTOR (see
  // vef_type_desc_t::binary_primary). The type must also declare from_binary()
  // and to_binary(). binary_primary is a VEF_PROTOCOL_6 feature, so this raises
  // the type's required protocol to VEF_PROTOCOL_6. The choice is permanent:
  // a later version of the extension cannot add or remove it for the type.
  constexpr auto binary_primary() const {
    detail::TypeBuilderState s = state_;
    s.desc.vef_desc.binary_primary = true;
    require_atleast_min(s.desc.vef_desc.protocol, VEF_PROTOCOL_6);
    return TypeBuilder<HasFromString, HasToString, HasCompare, ParamsType,
                       HasIntToParams, HasResolveParams, HasMaxPersistedLength,
                       HasVariableLength, HasPersistedLength,
                       HasIntrinsicDefaultStr, HasIntrinsicDefaultVdf, EFT,
                       Name>{s, embedded_funcs_};
  }

  // Upper bound on persisted_length across all valid parameterizations.
  // Required for parameterized types (parse + to_strings) — build()
  // static_asserts the pairing. Ignored for non-parameterized types
  // (persisted_length suffices there).
  //
  // Used only on the fix_fields-time constant-string inference path, where
  // the server has not yet inferred the params and so cannot consult
  // resolve_params to size the encode buffer. The server allocates this many
  // bytes, runs from_string with MaybeParams<P> unknown, then trims to
  // actual_len. After inference, normal row-time calls continue to use the
  // params-resolved persisted_length as today.
  constexpr auto max_persisted_length(int64_t len) const {
    detail::TypeBuilderState s = state_;
    s.desc.vef_desc.max_persisted_length = len;
    require_atleast_min(s.desc.vef_desc.protocol, VEF_PROTOCOL_3);
    return TypeBuilder<HasFromString, HasToString, HasCompare, ParamsType,
                       HasIntToParams, HasResolveParams,
                       /*HasMaxPersistedLength=*/true, HasVariableLength,
                       HasPersistedLength, HasIntrinsicDefaultStr,
                       HasIntrinsicDefaultVdf, EFT, Name>{s, embedded_funcs_};
  }

  // -------------------------------------------------------------------------
  // Parameterized type support
  // -------------------------------------------------------------------------

  // Declares the type parameterized, with P as its params struct. Must be
  // called before int_to_params() or resolve_params().
  //
  //   .params<P>()
  //
  // P must declare two static member functions:
  //   static P parse(const std::map<std::string, std::string>&);
  //   static void to_strings(const P&, std::map<std::string, std::string>&);
  //
  // parse turns the type's parameter text into a P. to_strings is its
  // inverse, needed by paths that produce a typed P at runtime (e.g.,
  // constant-string from_string pre-execute at fix_fields time) and need to
  // publish the equivalent string-form params back to the server.
  //
  // The SDK keeps one cache of parsed parameters per P, shared by every type
  // that uses P. Since the functions belong to P, the same text always gives
  // the same P. Types that read their parameters differently need different
  // params structs.
  //
  // The older form .params<P, &P::parse, &P::to_strings>() is deprecated
  // but still accepted, so extensions written against earlier SDKs keep
  // compiling. Any other functions are rejected.
  template <typename P>
  constexpr auto params() const {
    static_assert(!HasFromString && !HasToString && !HasCompare,
                  "vsql::TypeBuilder: .params<P>() must be called before "
                  ".from_string(), .to_string(), and .compare()");
    static_assert(detail::has_params_functions<P>::value,
                  "params<P>(): P must declare exactly one static member "
                  "function P::parse and exactly one P::to_strings");
    // if detail::has_params_functions<P>::value is false, the static_assert
    // above will fire, so the code below is never instantiated. The compiler
    // still needs to know to not parse the code below then, so we wrap it
    // in if constexpr.
    if constexpr (detail::has_params_functions<P>::value) {
      static_assert(
          std::is_same_v<decltype(&P::parse), func_builder::ParamsParseFunc<P>>,
          "params<P>(): P::parse must have signature static P "
          "parse(const std::map<std::string,std::string>&)");
      static_assert(
          std::is_same_v<decltype(&P::to_strings),
                         func_builder::ParamsToStringsFunc<P>>,
          "params<P>(): P::to_strings must have signature static void "
          "to_strings(const P&, std::map<std::string,std::string>&)");
      detail::TypeBuilderState s = state_;
      s.params_init_fn = &detail::bind_params_cache<P, &P::parse>;
      s.params_to_strings_init_fn =
          &detail::bind_params_to_strings_cache<P, &P::to_strings>;
      require_atleast_min(s.desc.vef_desc.protocol, VEF_PROTOCOL_3);
      return TypeBuilder<HasFromString, HasToString, HasCompare, P,
                         HasIntToParams, HasResolveParams,
                         HasMaxPersistedLength, HasVariableLength,
                         HasPersistedLength, HasIntrinsicDefaultStr,
                         HasIntrinsicDefaultVdf, EFT, Name>{s, embedded_funcs_};
    }
  }

  // The older form, kept so extensions written against earlier SDKs keep
  // compiling. Only P's own functions are accepted.
  //
  // TODO(villagesql-general): remove once every supported stable SDK has
  // .params<P>(), so no extension needs this form. Delete the
  // extension_params_deprecated_form test with it.
  template <typename P, auto Parse, auto ToStrings>
  [[deprecated("use .params<P>(); it takes P::parse and P::to_strings from P")]]
  constexpr auto params() const {
    if constexpr (detail::has_params_functions<P>::value) {
      static_assert(detail::same_function<Parse, &P::parse>(),
                    "params<P, &Parse, &ToStrings>(): Parse must be &P::parse. "
                    "A type's parse function is always its params struct's "
                    "P::parse. Prefer .params<P>().");
      static_assert(detail::same_function<ToStrings, &P::to_strings>(),
                    "params<P, &Parse, &ToStrings>(): ToStrings must be "
                    "&P::to_strings. A type's to_strings function is always "
                    "its params struct's P::to_strings. Prefer .params<P>().");
    }
    return params<P>();
  }

  // Rejects .params<P, &P::parse>() with a readable message instead of a
  // compiler's "no matching function" error.
  template <typename P, auto Func>
  constexpr auto params() const {
    static_assert(detail::always_false_value<Func>, "params<P>(): pass only P");
    return params<P>();
  }

  // int_to_params: VDF that converts MYTYPE(N) integer to a params string.
  // Auto-generates VDF name "TYPENAME::int_to_params".
  // Function signature: bool fn(int64_t, std::map<std::string,std::string>&,
  //                             char* error_msg)
  template <auto Func>
  constexpr auto int_to_params() const {
    using namespace detail;
    static_assert(
        std::is_same_v<decltype(Func), func_builder::IntToTypeParamsFunc>,
        "int_to_params<Func>() requires: "
        "bool fn(int64_t, std::map<std::string,std::string>&, char*)");
    constexpr const char *vdf_name =
        kTypeOpVdfName<Name, TypeOp::kIntToParams>.buf;
    auto inner = func_builder::make_int_to_params<Func>(vdf_name);
    TypeBuilderState s = state_;
    s.desc.vef_desc.int_to_params_vdf_name = vdf_name;
    require_atleast_min(s.desc.vef_desc.protocol, VEF_PROTOCOL_3);
    auto new_embedded = std::tuple_cat(embedded_funcs_, std::make_tuple(inner));
    return TypeBuilder<HasFromString, HasToString, HasCompare, ParamsType, true,
                       HasResolveParams, HasMaxPersistedLength,
                       HasVariableLength, HasPersistedLength,
                       HasIntrinsicDefaultStr, HasIntrinsicDefaultVdf,
                       decltype(new_embedded), Name>{s, new_embedded};
  }

  // resolve_params: VDF that validates params and computes storage sizes.
  // Auto-generates VDF name "TYPENAME::resolve_params".
  // Function signature (either overload is accepted):
  //   bool fn(const std::map<std::string,std::string>&,
  //           vsql::ResolvedTypeParams*, char* error_msg)
  //   bool fn(std::map<std::string,std::string>&,
  //           vsql::ResolvedTypeParams*, char* error_msg)
  // The second (non-const) form may rewrite the params map; the rewritten map
  // becomes the canonical parameter string persisted for the type and must
  // resolve idempotently.
  //
  // All parameter error checking should be done here. The parse function
  // (P::parse, registered via .params<P>()) runs against the canonicalized
  // output of resolve_params, so by the time parse sees the params they are
  // already known to be valid.
  //
  // The function must depend only on its input: ALTER EXTENSION calls it
  // before the target version's on_init runs, without services.
  template <auto Func>
  constexpr auto resolve_params() const {
    using namespace detail;
    static_assert(!HasResolveParams,
                  "resolve_params<Func>() called more than once; a type may "
                  "provide only one resolve_params (const or non-const)");
    static_assert(
        std::is_same_v<decltype(Func), func_builder::ResolveTypeParamsFunc> ||
            std::is_same_v<decltype(Func),
                           func_builder::ResolveTypeParamsMutableFunc>,
        "resolve_params<Func>() requires: "
        "bool fn(const std::map<std::string,std::string>&, "
        "vsql::ResolvedTypeParams*, char*) or "
        "bool fn(std::map<std::string,std::string>&, "
        "vsql::ResolvedTypeParams*, char*)");
    constexpr const char *vdf_name =
        kTypeOpVdfName<Name, TypeOp::kResolveParams>.buf;
    auto inner = func_builder::make_resolve_params<Func>(vdf_name);
    TypeBuilderState s = state_;
    s.desc.vef_desc.resolve_params_vdf_name = vdf_name;
    require_atleast_min(s.desc.vef_desc.protocol, VEF_PROTOCOL_3);
    auto new_embedded = std::tuple_cat(embedded_funcs_, std::make_tuple(inner));
    return TypeBuilder<HasFromString, HasToString, HasCompare, ParamsType,
                       HasIntToParams, true, HasMaxPersistedLength,
                       HasVariableLength, HasPersistedLength,
                       HasIntrinsicDefaultStr, HasIntrinsicDefaultVdf,
                       decltype(new_embedded), Name>{s, new_embedded};
  }

  // -------------------------------------------------------------------------
  // Auto-named template methods (SQL-callable, v3 ABI)
  //
  // VDF name is auto-generated as "TYPENAME::method" at compile time.
  // The named VDF is embedded in the TypeObject and registered automatically
  // by ExtensionBuilder::type().
  // -------------------------------------------------------------------------

  template <auto Func>
  constexpr auto from_string() const {
    using namespace detail;
    using OpP =
        typename func_builder::detail::TypeOpParamsType<decltype(Func)>::type;
    static_assert(
        std::is_same_v<OpP, ParamsType>,
        "vsql::TypeBuilder::from_string(): function params type is "
        "inconsistent with the declared params type — if the type uses "
        ".params<P>(), from_string must use TypeEncodeWithParamsFunc<P>; "
        "otherwise use TypeEncodeFunc");
    constexpr const char *vdf_name = kTypeOpVdfName<Name, TypeOp::kEncode>.buf;
    auto inner = func_builder::make_type_encode<Func>(
        vdf_name, state_.desc.vef_desc.name);
    TypeBuilderState s = state_;
    s.desc.vef_desc.encode_vdf_name = vdf_name;
    require_atleast_min(s.desc.vef_desc.protocol, VEF_PROTOCOL_3);
    auto new_embedded = std::tuple_cat(embedded_funcs_, std::make_tuple(inner));
    return TypeBuilder<true, HasToString, HasCompare, ParamsType,
                       HasIntToParams, HasResolveParams, HasMaxPersistedLength,
                       HasVariableLength, HasPersistedLength,
                       HasIntrinsicDefaultStr, HasIntrinsicDefaultVdf,
                       decltype(new_embedded), Name>{s, new_embedded};
  }

  // from_binary: optional encode from the type's binary form. Its function
  // takes the bytes as Span<const unsigned char> where from_string takes
  // std::string_view, and otherwise has the same contract.
  template <auto Func>
  constexpr auto from_binary() const {
    using namespace detail;
    using OpP =
        typename func_builder::detail::TypeOpParamsType<decltype(Func)>::type;
    static_assert(
        std::is_same_v<OpP, ParamsType>,
        "vsql::TypeBuilder::from_binary(): function params type is "
        "inconsistent with the declared params type — if the type uses "
        ".params<P>(), from_binary must use TypeEncodeBinaryWithParamsFunc<P>; "
        "otherwise use TypeEncodeBinaryFunc");
    constexpr const char *vdf_name =
        kTypeOpVdfName<Name, TypeOp::kEncodeBinary>.buf;
    auto inner = func_builder::make_type_encode_binary<Func>(
        vdf_name, state_.desc.vef_desc.name);
    TypeBuilderState s = state_;
    s.desc.vef_desc.from_binary_vdf_name = vdf_name;
    require_atleast_min(s.desc.vef_desc.protocol, VEF_PROTOCOL_5);
    auto new_embedded = std::tuple_cat(embedded_funcs_, std::make_tuple(inner));
    return TypeBuilder<HasFromString, HasToString, HasCompare, ParamsType,
                       HasIntToParams, HasResolveParams, HasMaxPersistedLength,
                       HasVariableLength, HasPersistedLength,
                       HasIntrinsicDefaultStr, HasIntrinsicDefaultVdf,
                       decltype(new_embedded), Name>{s, new_embedded};
  }

  template <auto Func>
  constexpr auto to_string() const {
    using namespace detail;
    using OpP =
        typename func_builder::detail::TypeOpParamsType<decltype(Func)>::type;
    static_assert(
        std::is_same_v<OpP, ParamsType>,
        "vsql::TypeBuilder::to_string(): function params type is inconsistent "
        "with the declared params type — if the type uses .params<P>(), "
        "to_string must use TypeDecodeWithParamsFunc<P>; otherwise use "
        "TypeDecodeFunc");
    constexpr const char *vdf_name = kTypeOpVdfName<Name, TypeOp::kDecode>.buf;
    auto inner = func_builder::make_type_decode<Func>(
        vdf_name, state_.desc.vef_desc.name);
    TypeBuilderState s = state_;
    s.desc.vef_desc.decode_vdf_name = vdf_name;
    require_atleast_min(s.desc.vef_desc.protocol, VEF_PROTOCOL_3);
    auto new_embedded = std::tuple_cat(embedded_funcs_, std::make_tuple(inner));
    return TypeBuilder<HasFromString, true, HasCompare, ParamsType,
                       HasIntToParams, HasResolveParams, HasMaxPersistedLength,
                       HasVariableLength, HasPersistedLength,
                       HasIntrinsicDefaultStr, HasIntrinsicDefaultVdf,
                       decltype(new_embedded), Name>{s, new_embedded};
  }

  // to_binary: optional decode to the type's binary form, the inverse of
  // from_binary. Its function writes the bytes to a BinaryResult where
  // to_string writes text to a StringResult, and otherwise has the same
  // contract.
  template <auto Func>
  constexpr auto to_binary() const {
    using namespace detail;
    using OpP =
        typename func_builder::detail::TypeOpParamsType<decltype(Func)>::type;
    static_assert(
        std::is_same_v<OpP, ParamsType>,
        "vsql::TypeBuilder::to_binary(): function params type is inconsistent "
        "with the declared params type — if the type uses .params<P>(), "
        "to_binary must use TypeDecodeBinaryWithParamsFunc<P>; otherwise use "
        "TypeDecodeBinaryFunc");
    constexpr const char *vdf_name =
        kTypeOpVdfName<Name, TypeOp::kDecodeBinary>.buf;
    auto inner = func_builder::make_type_decode_binary<Func>(
        vdf_name, state_.desc.vef_desc.name);
    TypeBuilderState s = state_;
    s.desc.vef_desc.to_binary_vdf_name = vdf_name;
    require_atleast_min(s.desc.vef_desc.protocol, VEF_PROTOCOL_5);
    auto new_embedded = std::tuple_cat(embedded_funcs_, std::make_tuple(inner));
    return TypeBuilder<HasFromString, HasToString, HasCompare, ParamsType,
                       HasIntToParams, HasResolveParams, HasMaxPersistedLength,
                       HasVariableLength, HasPersistedLength,
                       HasIntrinsicDefaultStr, HasIntrinsicDefaultVdf,
                       decltype(new_embedded), Name>{s, new_embedded};
  }

  template <auto Func>
  constexpr auto compare() const {
    using namespace detail;
    using OpP =
        typename func_builder::detail::TypeOpParamsType<decltype(Func)>::type;
    static_assert(
        std::is_same_v<OpP, ParamsType>,
        "vsql::TypeBuilder::compare(): function params type is inconsistent "
        "with the declared params type — if the type uses .params<P>(), "
        "compare must use TypeCompareWithParamsFunc<P>; otherwise use "
        "TypeCompareFunc");
    constexpr const char *vdf_name = kTypeOpVdfName<Name, TypeOp::kCompare>.buf;
    auto inner = func_builder::make_type_compare<Func>(
        vdf_name, state_.desc.vef_desc.name);
    TypeBuilderState s = state_;
    s.desc.vef_desc.compare_vdf_name = vdf_name;
    require_atleast_min(s.desc.vef_desc.protocol, VEF_PROTOCOL_3);
    auto new_embedded = std::tuple_cat(embedded_funcs_, std::make_tuple(inner));
    return TypeBuilder<HasFromString, HasToString, true, ParamsType,
                       HasIntToParams, HasResolveParams, HasMaxPersistedLength,
                       HasVariableLength, HasPersistedLength,
                       HasIntrinsicDefaultStr, HasIntrinsicDefaultVdf,
                       decltype(new_embedded), Name>{s, new_embedded};
  }

  template <auto Func>
  constexpr auto hash() const {
    using namespace detail;
    using OpP =
        typename func_builder::detail::TypeOpParamsType<decltype(Func)>::type;
    static_assert(
        std::is_same_v<OpP, ParamsType>,
        "vsql::TypeBuilder::hash(): function params type is inconsistent with "
        "the declared params type — if the type uses .params<P>(), hash must "
        "use TypeHashWithParamsFunc<P>; otherwise use TypeHashFunc");
    constexpr const char *vdf_name = kTypeOpVdfName<Name, TypeOp::kHash>.buf;
    auto inner =
        func_builder::make_type_hash<Func>(vdf_name, state_.desc.vef_desc.name);
    TypeBuilderState s = state_;
    s.desc.vef_desc.hash_vdf_name = vdf_name;
    require_atleast_min(s.desc.vef_desc.protocol, VEF_PROTOCOL_3);
    auto new_embedded = std::tuple_cat(embedded_funcs_, std::make_tuple(inner));
    return TypeBuilder<HasFromString, HasToString, HasCompare, ParamsType,
                       HasIntToParams, HasResolveParams, HasMaxPersistedLength,
                       HasVariableLength, HasPersistedLength,
                       HasIntrinsicDefaultStr, HasIntrinsicDefaultVdf,
                       decltype(new_embedded), Name>{s, new_embedded};
  }

  // intrinsic_default_str: literal string representation of the default value
  // for NOT NULL columns receiving NULL with IGNORE (e.g., "0" for an integer
  // type). The server encodes it via the type's from_string VDF at first use of
  // the type. Use intrinsic_default_vdf() instead when the default must be
  // computed.
  constexpr auto intrinsic_default_str(const char *str) const {
    detail::TypeBuilderState s = state_;
    s.desc.vef_desc.intrinsic_default_str = str;
    require_atleast_min(s.desc.vef_desc.protocol, VEF_PROTOCOL_3);
    return TypeBuilder<HasFromString, HasToString, HasCompare, ParamsType,
                       HasIntToParams, HasResolveParams, HasMaxPersistedLength,
                       HasVariableLength, HasPersistedLength,
                       /*HasIntrinsicDefaultStr=*/true, HasIntrinsicDefaultVdf,
                       EFT, Name>{s, embedded_funcs_};
  }

  // intrinsic_default_vdf: name of a separately-registered VDF that returns the
  // text form of the default value for a NOT NULL column receiving NULL with
  // IGNORE. The server encodes it with from_string.
  // The named VDF must be registered separately with make_intrinsic_default().
  //
  // TODO(villagesql-beta): embed intrinsic_default inline once the vsql API
  // supports auto-generating its VDF name too.
  constexpr auto intrinsic_default_vdf(const char *vdf_name) const {
    detail::TypeBuilderState s = state_;
    s.desc.vef_desc.intrinsic_default_vdf_name = vdf_name;
    require_atleast_min(s.desc.vef_desc.protocol, VEF_PROTOCOL_3);
    return TypeBuilder<HasFromString, HasToString, HasCompare, ParamsType,
                       HasIntToParams, HasResolveParams, HasMaxPersistedLength,
                       HasVariableLength, HasPersistedLength,
                       HasIntrinsicDefaultStr, /*HasIntrinsicDefaultVdf=*/true,
                       EFT, Name>{s, embedded_funcs_};
  }

  // -------------------------------------------------------------------------
  // build() — finalize to TypeObject<EFT>
  // -------------------------------------------------------------------------

  constexpr TypeObject<EFT> build() const {
    static_assert(
        HasFromString,
        "vsql::TypeBuilder: from_string() is required before build()");
    static_assert(HasToString,
                  "vsql::TypeBuilder: to_string() is required before build()");
    static_assert(HasCompare,
                  "vsql::TypeBuilder: compare() is required before build()");
    static_assert(!HasIntToParams || !std::is_void_v<ParamsType>,
                  "vsql::TypeBuilder: params<P>() is required when "
                  "int_to_params() is used");
    static_assert(!HasResolveParams || !std::is_void_v<ParamsType>,
                  "vsql::TypeBuilder: params<P>() is required when "
                  "resolve_params() is used");
    static_assert(
        std::is_void_v<ParamsType> || HasResolveParams,
        "vsql::TypeBuilder: resolve_params() is required when params<P>() is "
        "used — a parameterized type must declare a resolver; int_to_params() "
        "is the optional TYPE(N) shorthand.");
    static_assert(
        !HasIntToParams || HasResolveParams,
        "vsql::TypeBuilder: resolve_params() is required when int_to_params() "
        "is used — int_to_params() only converts the TYPE(N) shorthand into a "
        "parameter string, while resolve_params() is the gate that validates "
        "the parameters and resolves the storage size. Without "
        "resolve_params() "
        "the type is not parameterized and the length can never be resolved.");
    static_assert(
        std::is_void_v<ParamsType> || HasMaxPersistedLength,
        "vsql::TypeBuilder: parameterized types must call "
        ".max_persisted_length(N) before build() — required so constant-string "
        "type parameter inference can size its encode buffer. Pass the upper "
        "bound of persisted_length across all valid parameterizations.");
    static_assert(
        !HasVariableLength || HasMaxPersistedLength,
        "vsql::TypeBuilder: variable-length types must call "
        ".max_persisted_length(N) before build() — required so the server can "
        "allocate a buffer for the backing field.");
    static_assert(
        !HasMaxPersistedLength || HasVariableLength || HasResolveParams,
        "vsql::TypeBuilder: max_persisted_length() is only valid for "
        "variable-length or parameterized types; a fixed non-parameterized "
        "type must not set it.");
    static_assert(
        !(HasVariableLength && HasPersistedLength),
        "vsql::TypeBuilder: variable-length types must not declare a "
        "persisted_length() — their size is decided per value; declare only "
        "max_persisted_length().");
    static_assert(
        !(HasIntrinsicDefaultStr && HasIntrinsicDefaultVdf),
        "vsql::TypeBuilder: intrinsic_default_str() and "
        "intrinsic_default_vdf() "
        "are mutually exclusive — a type may declare at most one intrinsic "
        "default source.");
    return TypeObject<EFT>{state_.desc, embedded_funcs_, state_.params_init_fn,
                           state_.params_to_strings_init_fn};
  }

  // Cross-specialization and make_type access.
  template <bool, bool, bool, typename, bool, bool, bool, bool, bool, bool,
            bool, typename, const char *>
  friend class TypeBuilder;

  template <const char *N>
  friend constexpr TypeBuilder<false, false, false, void, false, false, false,
                               false, false, false, false, std::tuple<>, N>
  make_type();

 private:
  detail::TypeBuilderState state_;
  EFT embedded_funcs_;

  constexpr explicit TypeBuilder(const detail::TypeBuilderState &s,
                                 EFT ef = EFT{})
      : state_(s), embedded_funcs_(ef) {}

  constexpr void require_atleast_min(vef_protocol_t &cur,
                                     vef_protocol_t required) const {
    if (required > cur) cur = required;
  }
};

// =============================================================================
// make_type<Name>() — entry point
// =============================================================================
//
// Name must be a const char* — a pointer to a static constexpr char array
// declared with external or internal linkage, e.g.:
//
//   static constexpr const char kMyTypeName[] = "MYTYPE";
//   constexpr auto MYTYPE = vsql::make_type<kMyTypeName>()...build();

template <const char *Name>
constexpr TypeBuilder<false, false, false, void, false, false, false, false,
                      false, false, false, std::tuple<>, Name>
make_type() {
  detail::TypeBuilderState s{};
  s.desc.vef_desc.name = Name;
  s.desc.vef_desc.protocol = VEF_PROTOCOL_1;
  return TypeBuilder<false, false, false, void, false, false, false, false,
                     false, false, false, std::tuple<>, Name>{s};
}

}  // namespace vsql

#endif  // VILLAGESQL_VSQL_TYPE_BUILDER_H
