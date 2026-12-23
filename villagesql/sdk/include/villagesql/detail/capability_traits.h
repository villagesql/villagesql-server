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
// GNU General Public License, version 2.0, for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program; if not, see <https://www.gnu.org/licenses/>.

#ifndef VILLAGESQL_DETAIL_CAPABILITY_TRAITS_H
#define VILLAGESQL_DETAIL_CAPABILITY_TRAITS_H

#include <type_traits>

#include <villagesql/abi/types.h>

namespace vsql::detail {

// Primary template for capability traits. Each capability provides a
// specialization that defines:
//   static constexpr const char* kName;
//       The capability name the server looks up.
//   static constexpr const char* kCppTypeName;
//       The fully-qualified C++ type spelling of the wrapper class. Used
//       only for diagnostic messages from the per-.so CapabilityBase
//       registry (verify-with check), so authors see the same name they
//       wrote in source rather than the ABI string.
//   static constexpr const char* kVtableHash;
//       Version tag for the capability's C ABI vtable struct ("ver-1",
//       "ver-2", ...).  Sent on the wire and matched by strcmp against
//       the server's registered version.  Bump the literal whenever the
//       struct's layout changes in a way the server cannot tolerate.
//   using CapabilityConfigType = ...;  (optional, present iff the
//       capability carries a configuration struct)
//       The C ABI struct type the extension passes as capability_config.
//       Its presence serves as a SFINAE tag in vef_register.h for
//       "this capability has a capability_config."
//   static constexpr const char* kCapabilityConfigHash;  (required if
//       CapabilityConfigType is defined)
//       Version tag for the capability_config struct, same form as
//       kVtableHash.
//   static constexpr void* vtable_destination(Capability* p);
//       The address inside *p where the server should write the
//       capability's vtable pointer at registration time. Returned as
//       void*; vef_register_impl casts it to void** for the wire entry.
//
// TODO(villagesql): kVtableHash and kCapabilityConfigHash are manually
// maintained version strings ("ver-1", "ver-2", ...), not actual hashes of
// the struct layout. Either compute a real hash of the ABI struct at compile
// time (e.g. a constexpr CRC over field sizes) so mismatches are caught
// automatically, or rename these to kVtableVersion / kCapabilityConfigVersion
// to reflect what they actually are.
//
// A capability reached through slots instead of the registry defines these
// instead of kVtableHash, vtable_destination() and the capability_config
// members:
//   static constexpr vef_protocol_t kSlotProtocol;
//       The protocol that added its slots. .with() raises the extension's
//       minimum protocol to it.
//
// If it uses a service slot, it also defines:
//   using ServiceType = ...;
//       The service sub-struct the slot points to.
//   static constexpr vef_slot_tag_t kServiceTag;
//       The tag the sub-struct must carry. A wrapper method that uses a field
//       appended later checks the server's protocol when it is called, so the
//       extension still loads on a server without it.
//   static const ServiceType *service_slot(const vef_register_arg_t *arg);
//       Reads the slot. Called only at kSlotProtocol or later.
//   static const ServiceType **service_destination(Capability* p);
//       Where the SDK publishes the service for the wrapper to use.
//
// If it uses a request slot, it also defines:
//   using RequestType = ...;
//       The request sub-struct the slot points to. Every wrapper of the
//       feature adds one item to it, so the SDK owns it and fills it once all
//       the extension's wrappers are known.
//   using RequestItemType = ...;
//       What each item of the request points to.
//   static constexpr vef_slot_tag_t kRequestTag;
//       The tag the SDK puts in the request's header.
//   static const RequestItemType *request_item(const Capability* p);
//       The wrapper's item. Its address identifies the wrapper to the server.
//   static const RequestType **request_slot(vef_registration_t *reg);
//       The field in the registration where the SDK puts the request.
//
// .with(Capability&) on ExtensionBuilder reads these from the
// specialization keyed by the user's wrapper type.
template <typename Capability>
struct CapabilityTraits;

// True for a capability reached through a slot rather than the registry.
template <typename Traits, typename = void>
struct has_slot : std::false_type {};
template <typename Traits>
struct has_slot<Traits, std::void_t<decltype(Traits::kSlotProtocol)>>
    : std::true_type {};

// True for a slot capability that uses a service slot.
template <typename Traits, typename = void>
struct has_service_slot : std::false_type {};
template <typename Traits>
struct has_service_slot<Traits, std::void_t<typename Traits::ServiceType>>
    : std::true_type {};

// True for a slot capability that uses a request slot.
template <typename Traits, typename = void>
struct has_request_slot : std::false_type {};
template <typename Traits>
struct has_request_slot<Traits, std::void_t<typename Traits::RequestType>>
    : std::true_type {};

// The minimum protocol an extension needs to use this capability.
template <typename Capability>
constexpr vef_protocol_t capability_min_protocol() {
  using Traits = CapabilityTraits<Capability>;
  if constexpr (has_slot<Traits>::value) {
    return Traits::kSlotProtocol;
  } else {
    return VEF_PROTOCOL_3;
  }
}

}  // namespace vsql::detail

#endif  // VILLAGESQL_DETAIL_CAPABILITY_TRAITS_H
