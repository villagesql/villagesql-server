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
// VEF LEGACY ABI HEADER — FROZEN REGISTRY FORM
// =============================================================================
// The preview capability registry form of ping, which the Rust SDK uses at
// protocols 3 and 5. Extensions built with this SDK reach ping through its
// service slot instead (abi/preview/ping.h). This header is frozen: the
// released Rust crate vendors it, so any change breaks that crate. It is
// removed once the Rust SDK moves to slots. See villagesql/abi/README.md.
// =============================================================================

#ifndef VILLAGESQL_ABI_LEGACY_PING_H
#define VILLAGESQL_ABI_LEGACY_PING_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

// Preview capability: "vsql::preview::ping"
//
// A trivial capability used to exercise and test the preview capability
// registration system. The server provides a single ping() function that
// returns a monotonically incrementing counter.

#define VEF_PREVIEW_PING_NAME "vsql::preview::ping"

// Capability ABI version compiled into this SDK snapshot.
// Extensions can compare this against abi_->version at runtime to determine
// which fields the server supports.
#define VEF_PREVIEW_PING_ABI_VERSION 1

// Returns a monotonically incrementing counter. Used to verify that the
// capability system is wired up correctly end-to-end.
typedef uint64_t (*vef_ping_fn)(void);

typedef struct {
  // Capability ABI version. Always the first field in every capability vtable.
  // Extensions must check this before accessing fields added in later versions.
  uint32_t version;

  // version >= 1
  vef_ping_fn ping;
} vef_preview_ping_t;

#ifdef __cplusplus
}
#endif

#endif  // VILLAGESQL_ABI_LEGACY_PING_H
