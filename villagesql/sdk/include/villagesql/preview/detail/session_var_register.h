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

#ifndef VILLAGESQL_PREVIEW_DETAIL_SESSION_VAR_REGISTER_H
#define VILLAGESQL_PREVIEW_DETAIL_SESSION_VAR_REGISTER_H

#include <villagesql/abi/preview/session_var.h>
#include <villagesql/detail/capability_traits.h>
#include <villagesql/preview/session_var.h>

namespace vsql::detail {

template <size_t N>
struct CapabilityTraits<::vsql::preview_session_var::SessionVarCapability<N>> {
  static constexpr const char *kName = VEF_PREVIEW_SESSION_VAR_NAME;
  static constexpr const char *kCppTypeName =
      "vsql::preview_session_var::SessionVarCapability";

  static constexpr vef_protocol_t kSlotProtocol = VEF_SESSION_VAR_SLOT_PROTOCOL;

  using ServiceType = vef_session_var_service_t;
  static constexpr vef_slot_tag_t kServiceTag =
      VEF_SLOT_TAG_SESSION_VAR_SERVICE;

  static const ServiceType *service_slot(const vef_register_arg_t *arg) {
    return arg->session_var;
  }
  static const ServiceType **service_destination(
      ::vsql::preview_session_var::SessionVarCapability<N> *p) noexcept {
    return &p->abi_;
  }

  using RequestType = vef_session_var_request_t;
  using RequestItemType = vef_session_var_descriptor_list_t;
  static constexpr vef_slot_tag_t kRequestTag =
      VEF_SLOT_TAG_SESSION_VAR_REQUEST;

  static const RequestItemType *request_item(
      const ::vsql::preview_session_var::SessionVarCapability<N> *p) noexcept {
    return &p->descriptor_list;
  }
  static const RequestType **request_slot(vef_registration_t *reg) {
    return &reg->session_var;
  }
};

}  // namespace vsql::detail

#endif  // VILLAGESQL_PREVIEW_DETAIL_SESSION_VAR_REGISTER_H
