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

#ifndef VILLAGESQL_SERVICES_PREVIEW_PING_H
#define VILLAGESQL_SERVICES_PREVIEW_PING_H

#include "villagesql/sdk/include/villagesql/abi/legacy/ping.h"
#include "villagesql/sdk/include/villagesql/abi/preview/ping.h"

namespace villagesql::services {

// Returns the server-side vtable for the "vsql::preview::ping" preview
// capability.
vef_preview_ping_t *preview_ping_vtable();

// Returns the ping service the server places in vef_register_arg_t.ping.
const vef_ping_service_t *ping_service();

}  // namespace villagesql::services

#endif  // VILLAGESQL_SERVICES_PREVIEW_PING_H
