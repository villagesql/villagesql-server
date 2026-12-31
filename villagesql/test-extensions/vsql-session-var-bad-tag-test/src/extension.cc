// Copyright (c) 2026 VillageSQL Contributors
//
// This program is free software; you can redistribute it and/or modify
// it under the terms of the GNU General Public License, version 2.0,
// as published by the Free Software Foundation.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License, version 2.0, for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program; if not, write to the Free Software
// Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA

// vsql_session_var_bad_tag_test extension: declares one session variable
// through the session_var request slot, but the request carries the ping
// service's tag instead of VEF_SLOT_TAG_SESSION_VAR_REQUEST, as if built
// against a dev layout where the slot held another struct. The server must
// reject it in the tag check, before it reads the list.
//
// The SDK puts the tag from the traits in the request's header, so this
// extension hand-rolls a wrapper and its CapabilityTraits with just the request
// slot and the wrong tag.

#include <villagesql/abi/preview/session_var.h>
#include <villagesql/detail/capability_base.h>
#include <villagesql/detail/capability_traits.h>
#include <villagesql/vsql.h>

using namespace vsql;

struct BadSessionVars : public ::vsql::detail::CapabilityBase<BadSessionVars> {
  BadSessionVars() {
    var.name = "rejected_var";
    var.comment = "Must never be registered";
    var.type = VEF_SESSION_VAR_INT;
    var.integer.def_val = 1;
    var.integer.min_val = 0;
    var.integer.max_val = 10;
    list.vars = vars;
    list.var_count = 1;
  }

  vef_session_var_desc_t var{};
  const vef_session_var_desc_t *vars[1] = {&var};
  vef_session_var_descriptor_list_t list{};
};

namespace vsql::detail {

template <>
struct CapabilityTraits<BadSessionVars> {
  static constexpr const char *kName = VEF_PREVIEW_SESSION_VAR_NAME;
  static constexpr const char *kCppTypeName = "BadSessionVars";
  static constexpr vef_protocol_t kSlotProtocol = VEF_SESSION_VAR_SLOT_PROTOCOL;

  using RequestType = vef_session_var_request_t;
  using RequestItemType = vef_session_var_descriptor_list_t;
  static constexpr vef_slot_tag_t kRequestTag = VEF_SLOT_TAG_PING_SERVICE;

  static const RequestItemType *request_item(const BadSessionVars *p) noexcept {
    return &p->list;
  }
  static const RequestType **request_slot(vef_registration_t *reg) noexcept {
    return &reg->session_var;
  }
};

}  // namespace vsql::detail

static BadSessionVars g_vars;

VEF_GENERATE_ENTRY_POINTS(make_extension().with(g_vars))
