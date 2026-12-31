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

#ifndef VILLAGESQL_SERVICES_PREVIEW_SESSION_VAR_H
#define VILLAGESQL_SERVICES_PREVIEW_SESSION_VAR_H

#include <string>

#include "villagesql/sdk/include/villagesql/abi/preview/session_var.h"
#include "villagesql/services/capability_registry.h"

namespace villagesql::services {

// Returns the server-side vtable for the "vsql::session_var" preview
// capability.
vef_preview_session_var_t *preview_session_var_vtable();

// on_populate callback: registers the extension's session-scoped (THD-local)
// system variables with MySQL. Returns true on error (sets error_message),
// false on success.
bool on_populate_session_var(const PopulateContext &ctx,
                             std::string &error_message);

// on_depopulate callback: unregisters the extension's session variables.
// Returns true if any variable could not be unregistered.
bool on_depopulate_session_var(const DepopulateContext &ctx);

// Returns the session_var service the server places in
// vef_register_arg_t.session_var.
const vef_session_var_service_t *session_var_service();

// Active slot hooks for vef_registration_t.session_var. Populate registers the
// variables of every descriptor list in the request, in order. If one fails, it
// unregisters the lists it registered and returns true with error_message set.
// Depopulate unregisters them in reverse and returns true if some could not be.
bool populate_session_var_request(const PopulateContext &ctx,
                                  const vef_slot_header_t *config,
                                  std::string &error_message);
bool depopulate_session_var_request(const DepopulateContext &ctx,
                                    const vef_slot_header_t *config);

}  // namespace villagesql::services

#endif  // VILLAGESQL_SERVICES_PREVIEW_SESSION_VAR_H
