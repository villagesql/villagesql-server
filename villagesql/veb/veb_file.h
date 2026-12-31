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

#ifndef VILLAGESQL_VEB_VEB_FILE_H_
#define VILLAGESQL_VEB_VEB_FILE_H_

#include <map>
#include <set>
#include <string>
#include <string_view>

#include "villagesql/sdk/include/villagesql/abi/types.h"

class THD;
namespace villagesql::services {
struct PopulateContext;
struct DepopulateContext;
}  // namespace villagesql::services

namespace villagesql {
namespace veb {

// Check that an extension name is valid: 1 to 64 characters from letters,
// digits, '_' and '-', starting with a letter and ending with a letter or
// digit. Returns false if valid; otherwise returns true and writes the reason
// to error_message.
bool check_extension_name(std::string_view name, std::string &error_message);

// Check that an extension version can be used in a VEB file or directory name:
// 1 to 64 characters from letters, digits, '.', '_', '+' and '-', starting and
// ending with a letter or digit. This rules out "/", "." and "..", so a version
// cannot point outside veb_dir. Versions are otherwise free-form; semver is not
// required. Returns false if valid; otherwise returns true and writes the
// reason to error_message.
bool check_extension_version(std::string_view version,
                             std::string &error_message);

// A .veb file found in veb_dir for one extension, with its manifest checked.
struct ResolvedVeb {
  // Full path to the .veb file.
  std::string path;
  // The path relative to veb_dir, for messages.
  std::string display_name;
  // The version from the manifest.
  std::string version;
};

enum class VebResolveStatus { kFound, kNotFound, kError };

// Find the .veb file for an extension in veb_dir and check its manifest. This
// is the one place that maps an extension name and version to a file; INSTALL,
// ALTER EXTENSION, startup, applying a queued update at restart, and clone
// validation all use it.
//
// Files are looked up in this order. The last two layouts are deprecated.
//   1. {name}/{version}/{name}.veb
//   2. {name}-{version}.veb
//   3. {name}.veb
//
// With a version, uses the first of these that exists, where {name}.veb counts
// only if its manifest has that version. A version that fails
// check_extension_version is never used to build a path, so only {name}.veb is
// tried for it; callers that take a version from SQL reject such versions
// before calling this.
//
// With an empty version, uses the only {name}/{version}/{name}.veb. If there is
// none, uses {name}.veb, else the only {name}-{version}.veb. More than one
// version in the same layout is an error, because the caller must name the
// version.
//
// The manifest's name must equal `name`, and the manifest's version must equal
// the version in the path or the one requested.
//
// Returns kFound and fills resolved on success. Returns kNotFound if no file
// matches, and kError for anything else (an unreadable file or manifest, a
// mismatch, an ambiguous lookup, an invalid name); both write the reason to
// error_message. Does not raise errors in the diagnostics area; the caller
// decides how to report them.
VebResolveStatus resolve_veb(const std::string &name,
                             const std::string &version, ResolvedVeb &resolved,
                             std::string &error_message);

// Check that the .veb file for an installed extension is still in veb_dir with
// the given version and sha256, without loading it. This is the bar that
// startup requires. Returns false if it matches; otherwise returns true and
// writes the reason to error_message.
bool extension_matches_on_disk(const std::string &name,
                               const std::string &expected_version,
                               const std::string &expected_sha256,
                               std::string &error_message);

// Calculate SHA256 hash of a file, return as 64-character hex string
// Uses SHA_EVP256() from MySQL's sha2.h
// Returns false on success, true on error
bool calculate_file_sha256(const std::string &filepath, std::string &hash_hex);

// Expand VEB archive to directory:
//   {datadir}/.veb_expansion_cache/{name}/{sha256}/
//
// Opens the file that resolve_veb() found.
//
// Directory structure created:
//   .veb_expansion_cache/
//     my_extension/
//       abc123def.../        (SHA256 of my_extension.veb)
//         manifest.json
//         lib/
//           my_extension.so
//
// Extraction goes to .veb_expansion_cache/{name}/.tmp.{sha256}/ and is renamed
// to {sha256}/ once the tree is on stable storage, so a {sha256} directory is
// never half-written and an expansion that fails partway leaves any previous
// one intact. If {sha256}/ already exists and holds a loadable .so, extraction
// is skipped.
//
// Returns false on success, true on error
// On success, expanded_path contains full path, sha256_hash contains hash, and
// the expansion holds a non-empty lib/{name}.so.
//
// A VEB carrying no such file is rejected here rather than on the load step,
// because here the tree has just been extracted and the absence can be reported
// against the package. open_vef_extension() is given only a path, so it cannot
// tell a bad package from a damaged cache; it asserts on this guarantee
// instead.
bool expand_veb_to_directory(const std::string &name, const ResolvedVeb &veb,
                             std::string &expanded_path,
                             std::string &sha256_hash);

// The structural version of the clone extension payload (see
// serialize_installed_extensions). Bump if the JSON envelope changes shape.
const int CLONE_EXTENSION_PAYLOAD_FORMAT = 1;

// Serialize the currently installed extensions into an opaque, self-describing
// payload for transport. Used by the clone donor: the clone plugin carries this
// payload verbatim to the recipient without interpreting it. The encoding is
// private to villagesql/veb. The envelope carries:
//   - format: CLONE_EXTENSION_PAYLOAD_FORMAT (envelope structure version)
//   - server_version: donor VillageSQL build version (GetBuildVersion())
//   - schema_version: donor villagesql.* schema version
//   - build_id, build_commit: donor VEF build ID and its commit
//   - extensions: array of {name, version, veb_sha256, protocol}, where
//     protocol is the one the extension registered, omitted if unknown
// Returns the empty string when nothing is installed. Taken under the
// victionary read guard.
std::string serialize_installed_extensions();

// Validate that every extension described by a payload produced by
// serialize_installed_extensions() is available on THIS server, applying the
// same existence/version/sha256 bar as load_installed_extensions() at startup
// (so "validation passes" <=> "startup will succeed"). A dev extension also
// needs the donor's build ID to equal this server's, because startup checks
// the extension's build ID against the server's. Used by the clone
// recipient during the handshake, before any data is transferred.
//
// Returns false on success (all extensions available). On the first failure
// returns true and, if error_message is non-null, writes a human-readable
// diagnostic to it. Raises nothing in the diagnostics area, so the caller can
// surface a single error of its own. An empty payload is valid and returns
// false.
bool validate_cloned_extensions(const std::string &payload,
                                std::string *error_message);

// Load all installed extensions from villagesql.extensions table
// Called during server startup after VictionaryClient initialization
// For each extension:
//   - Validates the .veb file exists
//   - Validates manifest.json version matches database
//   - Re-expands archive if .so is missing from expansion cache
//   - Does NOT execute SQL
// After loading all extensions, calls cleanup_orphaned_expansion_directories()
// Returns false on success, true on error
bool load_installed_extensions(THD *thd);

// Remove expansion-cache directories that no installed extension needs.
// `kept_expansions` maps each installed extension's name to the sha256 values
// of the expansions to keep. Removes the whole {name}/ directory of an
// extension not in the map. For one in the map, removes staging directories
// and every {sha256}/ directory not in its set. Leaves entries alone that
// look like neither. Called during startup loading.
void cleanup_orphaned_expansion_directories(
    const std::map<std::string, std::set<std::string>> &kept_expansions);

// The highest VEF protocol version this server build supports.
// Exposed as the @@villagesql_vef_server_protocol system variable.
extern const vef_protocol_t vef_server_protocol_version;

struct ExtensionRegistration {
  vef_registration_t *registration;

  // Negotiated protocol: min(server_protocol, extension_protocol).
  // Set during load_vef_extension; used for all VDF calls and unregistration.
  vef_protocol_t negotiated_protocol{VEF_PROTOCOL_1};

  std::string so_path;
  void *dlhandle;
  vef_unregister_func_t unregister_func;
};

// Load a VEF extension from a .so file and get the registration.
//
// The caller is responsible for calling unload_vef_extension() when done.
//
// Returns false on success, true on error.
// On success, all fields in registration are populated.
// On error, a message is written to error_message so that it can be logged,
// and/or returned to the client.
bool load_vef_extension(const villagesql::services::PopulateContext &ctx,
                        const std::string &so_path, vef_protocol_t max_protocol,
                        ExtensionRegistration &registration,
                        std::string &error_message);

// Unload a VEF extension .so file.
// ctx is passed through to on_depopulate for each capability. If a capability
// cannot release something the server still references, the .so is left
// loaded until restart (see depopulate_capabilities()).
// After this call, the ExtensionRegistration should not be used.
void unload_vef_extension(const villagesql::services::DepopulateContext &ctx,
                          const ExtensionRegistration &registration);

// Call the extension's own load / unload hooks (the builder's on_init() and
// on_deinit()). Both are no-ops for an extension that declares no hook or was
// built before the hooks existed.
//
// on_init runs after the extension's capabilities are populated and on_deinit
// before they are depopulated, so an extension sees the same live capabilities
// in both. load_vef_extension and unload_vef_extension already call these; the
// shutdown path calls run_extension_on_deinit directly because it depopulates
// capabilities and unloads the .so in two separate phases.
//
// The pair is symmetric: the unload hook runs only for a registration that
// reached the load hook, and each call runs at most once per load.
void run_extension_on_init(const vef_registration_t *reg);
void run_extension_on_deinit(const vef_registration_t *reg);

// Open the .so and call vef_register: dlopen, look up the entry-point
// symbols, invoke vef_register, validate the returned protocol. Does NOT
// run any capability populate hooks. The caller observes only what the
// target's vef_register declares; nothing in the live server is mutated by
// the open beyond whatever the target's own static initializers do.
//
// Used by the version-update pre-check path so it can inspect a target
// package without populating capabilities into the running server (which
// would touch process-global state for the wrong reasons). The pre-check
// also calls the target's resolve_params VDFs, which therefore run without
// on_init or services.
//
// The full load_vef_extension above is composed from this open plus a
// populate_capabilities step; use that for the install/startup paths.
//
// Returns false on success, true on error (error_message populated).
bool open_vef_extension(const std::string &so_path, vef_protocol_t max_protocol,
                        ExtensionRegistration &registration,
                        std::string &error_message);

// Checks the registration returned by vef_register against the invariants
// every consumer of it relies on, so that each one is stated and enforced
// once here rather than rediscovered (or forgotten) downstream:
//
//   - funcs[] and types[] hold exactly func_count/type_count non-NULL
//     descriptors. Consumers walk these arrays on the count alone --
//     parse_extension_registration(), RunUpdatePreCheck() and the
//     extension_registration system view.
//   - every function descriptor is callable and describable: it has a name,
//     a vdf pointer, a signature, a params array matching its param_count,
//     and a named type wherever it declares VEF_TYPE_CUSTOM. validate.cc
//     dereferences signature unconditionally, vdf_handler calls vdf with no
//     NULL check, and the CUSTOM type name is otherwise only guarded by a
//     debug assert in types/util.cc.
//   - every type descriptor has a name and a positive
//     max_decode_buffer_length. RunUpdatePreCheck reads the name to decide
//     which types a target version keeps, and TypeDecoder allocates the
//     buffer size.
//
// Only protocol-1 fields are read, so this applies to every extension
// regardless of the protocol it declares.
//
// This is what a registration must *be*, not what a server will accept from
// it: semantic rules (identifier legality, aggregate callback pairing,
// duplicate names, buffer lengths) stay in parse_extension_registration(),
// which has the extension name and protocol context to report them well.
//
// Called by open_vef_extension(); exposed for unit testing.
//
// Returns false when the registration is well formed, true on error (a
// message is written to error_message).
bool check_vef_registration(const vef_registration_t *registration,
                            std::string &error_message);

// Symmetric counterpart to open_vef_extension: vef_unregister + dlclose, no
// capability depopulate. Pair with open_vef_extension. Calling this on a
// registration obtained from the full load_vef_extension would leak
// capability state.
void close_vef_extension(const ExtensionRegistration &registration);

// Get the path to the .so file for an extension
// Uses the convention:
// {datadir}/.veb_expansion_cache/{name}/{sha256}/lib/{name}.so Returns empty
// string if path cannot be constructed
std::string get_extension_so_path(const std::string &extension_name,
                                  const std::string &sha256);

// Resolve the target VEB on disk and construct the dlopen-ready path to its
// .so. On success returns false and populates *resolved_sha with the target
// VEB's on-disk sha256 and *so_path with the .so path. On failure returns
// true; *error_message is populated with a human-readable reason.
//
// Note: expand_veb_to_directory (called inside) may also emit villagesql_error
// as a side effect on some failure paths. Callers in a SQL context can rely
// on that; callers in a non-SQL context (e.g. bootstrap load) should use
// *error_message and ignore whatever villagesql_error emitted.
bool ResolveTargetSoPath(const std::string &extension_name,
                         const std::string &target_version,
                         std::string *resolved_sha, std::string *so_path,
                         std::string *error_message);

}  // namespace veb
}  // namespace villagesql

#endif  // VILLAGESQL_VEB_VEB_FILE_H_
