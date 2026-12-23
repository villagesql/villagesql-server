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

#ifndef VILLAGESQL_PREVIEW_DETAIL_PING_REGISTER_H
#define VILLAGESQL_PREVIEW_DETAIL_PING_REGISTER_H

#include <villagesql/abi/preview/ping.h>
#include <villagesql/detail/capability_traits.h>
#include <villagesql/preview/ping.h>

namespace vsql::detail {

template <>
struct CapabilityTraits<::vsql::preview_ping::PingCapability> {
  // Only names the capability in SDK errors. The registry name is in the
  // legacy header, which this SDK does not use.
  static constexpr const char *kName = "vsql::preview::ping";
  static constexpr const char *kCppTypeName =
      "vsql::preview_ping::PingCapability";

  static constexpr vef_protocol_t kSlotProtocol = VEF_PING_SLOT_PROTOCOL;
  using ServiceType = vef_ping_service_t;
  static constexpr vef_slot_tag_t kServiceTag = VEF_SLOT_TAG_PING_SERVICE;

  static const ServiceType *service_slot(const vef_register_arg_t *arg) {
    return arg->ping;
  }
  static const ServiceType **service_destination(
      ::vsql::preview_ping::PingCapability *p) noexcept {
    return &p->abi_;
  }
};

}  // namespace vsql::detail

#endif  // VILLAGESQL_PREVIEW_DETAIL_PING_REGISTER_H
