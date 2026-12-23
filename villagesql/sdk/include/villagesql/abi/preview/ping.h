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

// =============================================================================
// VEF PREVIEW ABI HEADER — UNSTABLE BINARY INTERFACE
// =============================================================================
// This header is both:
//   - an ABI header — extension authors should use the C++ API in
//     <villagesql/vsql.h>, not these raw types. See villagesql/abi/README.md.
//   - a preview capability — API and ABI may change or be removed without
//     notice. See villagesql/preview/README.md.
// =============================================================================

#ifndef VILLAGESQL_ABI_PREVIEW_PING_H
#define VILLAGESQL_ABI_PREVIEW_PING_H

#include <stdint.h>

#include "../types.h"

#ifdef __cplusplus
extern "C" {
#endif

// Ping: a trivial feature used to exercise and test slots. The server
// provides a single ping() function that returns a monotonically incrementing
// counter. The registry form that the Rust SDK uses is in abi/legacy/ping.h.

// Service slot form of ping, reached through vef_register_arg_t.ping. It
// replaces the registry capability for extensions that register at
// VEF_PING_SLOT_PROTOCOL or later.
typedef struct vef_ping_service_t {
  // tag = VEF_SLOT_TAG_PING_SERVICE
  vef_slot_header_t header;

  // protocol >= VEF_PING_SLOT_PROTOCOL
  // Returns a monotonically incrementing counter.
  uint64_t (*ping)(void);
} vef_ping_service_t;

#ifdef __cplusplus
}
#endif

#endif  // VILLAGESQL_ABI_PREVIEW_PING_H
