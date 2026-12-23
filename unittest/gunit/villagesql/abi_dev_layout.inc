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

// Layout of the unstable protocol in the dev headers
// (villagesql/sdk/include/villagesql/abi/types.h): the fields added since the
// newest stable protocol, and the current size of every struct that a stable
// list allows to grow.  Included by abi_dev_check-t.cc with exact sizes.  See
// abi_layout_check.h.
//
// When you add a field to the dev ABI, add it here and update its struct's
// size.  When the unstable protocol is promoted to stable version N, this
// file becomes abi_vN_layout.inc, abi_vN_check-t.cc checks it against the
// stable_sdk/vN snapshot, and a new, empty dev list replaces it.

#define ABI_LIST "dev"

ABI_SIZE(vef_context_t, 4);
ABI_SIZE(vef_register_arg_t, 72);
ABI_FIELD(vef_register_arg_t, ping, 56);
ABI_FIELD(vef_register_arg_t, session_var, 64);
ABI_SIZE(vef_unregister_arg_t, 4);
ABI_FIELD(vef_type_params_t, token, 4);
ABI_SIZE(vef_inferred_type_params_t, 32);
ABI_SIZE(vef_vdf_args_t, 24);
ABI_SIZE(vef_signature_t, 32);
ABI_SIZE(vef_prerun_result_t, 32);
ABI_SIZE(vef_postrun_args_t, 8);
ABI_SIZE(vef_invalue_t, 48);
ABI_SIZE(vef_vdf_result_t, 80);
ABI_SIZE(vef_prerun_args_t, 40);
ABI_SIZE(vef_postrun_result_t, 16);
ABI_SIZE(vef_bind_types_args_t, 40);
ABI_SIZE(vef_bind_types_result_t, 40);
ABI_SIZE(vef_func_desc_t, 96);
ABI_SIZE(vef_type_desc_t, 176);
ABI_FIELD(vef_type_desc_t, collect_aggregate_vdf_name, 160);
ABI_FIELD(vef_type_desc_t, binary_primary, 168);
ABI_SIZE(vef_registration_t, 128);
ABI_FIELD(vef_registration_t, session_var, 120);

// Slots.  The header is embedded by value at the start of every sub-struct,
// so its size is fixed.
ABI_SIZE_FIXED(vef_slot_header_t, 4);
ABI_FIELD(vef_slot_header_t, tag, 0);
ABI_SLOT_TAG(VEF_SLOT_TAG_NONE, 0);
ABI_SLOT_TAG(VEF_SLOT_TAG_PING_SERVICE, 1);
ABI_SLOT_TAG(VEF_SLOT_TAG_SESSION_VAR_SERVICE, 2);
ABI_SLOT_TAG(VEF_SLOT_TAG_SESSION_VAR_REQUEST, 3);

// Slot sub-structs, from the feature headers.
ABI_SIZE(vef_ping_service_t, 16);
ABI_FIELD(vef_ping_service_t, header, 0);
ABI_FIELD(vef_ping_service_t, ping, 8);
ABI_SIZE(vef_session_var_service_t, 48);
ABI_FIELD(vef_session_var_service_t, header, 0);
ABI_FIELD(vef_session_var_service_t, get_session_int, 8);
ABI_FIELD(vef_session_var_service_t, get_session_str, 16);
ABI_FIELD(vef_session_var_service_t, resolve_int_handle, 24);
ABI_FIELD(vef_session_var_service_t, read_int, 32);
ABI_FIELD(vef_session_var_service_t, free_handle, 40);
ABI_SIZE(vef_session_var_request_t, 16);
ABI_FIELD(vef_session_var_request_t, header, 0);
ABI_FIELD(vef_session_var_request_t, count, 4);
ABI_FIELD(vef_session_var_request_t, items, 8);

// What the session_var request's items point to. The server reads them through
// the slot, so they are part of its layout too.
ABI_SIZE(vef_session_var_descriptor_list_t, 16);
ABI_FIELD(vef_session_var_descriptor_list_t, vars, 0);
ABI_FIELD(vef_session_var_descriptor_list_t, var_count, 8);
ABI_SIZE(vef_session_var_desc_t, 48);
ABI_FIELD(vef_session_var_desc_t, name, 0);
ABI_FIELD(vef_session_var_desc_t, comment, 8);
ABI_FIELD(vef_session_var_desc_t, type, 16);
ABI_FIELD(vef_session_var_desc_t, integer, 24);
ABI_FIELD(vef_session_var_desc_t, str, 24);
ABI_VALUE(VEF_SESSION_VAR_INT, 0);
ABI_VALUE(VEF_SESSION_VAR_STR, 1);

// Legacy registry structs, frozen for the Rust SDK, so their sizes are exact.
ABI_SIZE_FIXED(vef_preview_ping_t, 16);
ABI_FIELD(vef_preview_ping_t, version, 0);
ABI_FIELD(vef_preview_ping_t, ping, 8);
ABI_VALUE(VEF_PREVIEW_PING_ABI_VERSION, 1);

#undef ABI_LIST
