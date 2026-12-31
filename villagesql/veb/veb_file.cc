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

#include "villagesql/veb/veb_file.h"

#include <fcntl.h>
#include <algorithm>
#include <cstdarg>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string_view>
#include <system_error>
#include <unordered_set>
#include <vector>

#include "my_config.h"
#include "my_dbug.h"
#include "my_dir.h"
#include "my_sharedlib.h"
#include "my_sys.h"
#include "mysqld_error.h"
#include "scope_guard.h"
#include "sha2.h"
#include "sql/auth/auth_common.h"
#include "sql/iterators/row_iterator.h"
#include "sql/mysqld.h"
#include "sql/sql_base.h"
#include "sql/sql_class.h"
#include "sql/sql_executor.h"
#include "sql/sql_udf.h"
#include "sql/table.h"
#include "sql_string.h"
#include "villagesql/include/bounded_message.h"
#include "villagesql/include/error.h"
#include "villagesql/include/metrics.h"
#include "villagesql/include/version.h"
#include "villagesql/schema/schema_manager.h"
#include "villagesql/schema/victionary_client.h"
#include "villagesql/services/capability_registry.h"
#include "villagesql/services/preview/ping.h"
#include "villagesql/services/sys_var_access.h"
#include "villagesql/veb/register.h"
#include "villagesql/veb/sql_extension.h"
#include "villagesql/veb/sql_extension_update_precheck.h"
#include "villagesql/veb/validate.h"

// Generated with this server's build ID, from the same configure as its SDK.
#include "sdk/include/villagesql/build_id.h"

#include <archive.h>
#include <archive_entry.h>

// RapidJSON for manifest parsing
// IMPORTANT: my_rapidjson_size_t.h must come BEFORE rapidjson headers
// clang-format off
#include "my_rapidjson_size_t.h"
#include <rapidjson/document.h>
#include <rapidjson/error/en.h>
#include <rapidjson/error/error.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>
// clang-format on

namespace villagesql {
namespace veb {

const vef_protocol_t vef_server_protocol_version = VEF_PROTOCOL_CURRENT;

static std::string get_expansion_cache_base_path() {
  char path_buf[FN_REFLEN];
  fn_format(path_buf, ".veb_expansion_cache", mysql_real_data_home, "", 0);
  return std::string(path_buf);
}

#ifndef _WIN32
// fsync a single directory so the entries created inside it are durable.
// Opening the directory read-only and syncing the fd is the POSIX idiom for
// this. Failures are logged and swallowed: some filesystems (tmpfs and certain
// overlays, e.g. the ones mysql-test-run.pl --mem uses) reject fsync on a
// directory.
static void sync_directory(const char *dir_path) {
  File fd = my_open(dir_path, O_RDONLY, MYF(0));
  if (fd < 0) {
    LogVSQL(WARNING_LEVEL, "Could not open directory to fsync: %s (errno %d)",
            dir_path, my_errno());
    return;
  }
  if (my_sync(fd, MYF(0)) != 0) {
    LogVSQL(WARNING_LEVEL, "Could not fsync directory: %s (errno %d)", dir_path,
            my_errno());
  }
  my_close(fd, MYF(0));
}

// fsync one regular file by path so its data reaches stable storage.
static void sync_file(const char *file_path) {
  File fd = my_open(file_path, O_RDONLY, MYF(0));
  if (fd < 0) {
    LogVSQL(WARNING_LEVEL, "Could not open file to fsync: %s (errno %d)",
            file_path, my_errno());
    return;
  }
  if (my_sync(fd, MYF(0)) != 0) {
    LogVSQL(WARNING_LEVEL, "Could not fsync file: %s (errno %d)", file_path,
            my_errno());
  }
  my_close(fd, MYF(0));
}

// Force a freshly extracted VEB tree to sync to storage. Sync every regular
// file first, then every directory (a file is durable only once both its data
// and its containing directory entry are synced), walking from the leaf
// expansion dir up through its ancestors to the datadir.
static void sync_expanded_tree(const std::string &expanded_path,
                               const std::string &name_dir,
                               const std::string &base_path) {
  std::error_code ec;
  std::vector<std::string> dirs;
  for (std::filesystem::recursive_directory_iterator
           it(expanded_path, std::filesystem::directory_options::none, ec),
       end;
       !ec && it != end; it.increment(ec)) {
    std::error_code sec;
    std::filesystem::file_status status = it->symlink_status(sec);
    if (sec) continue;
    if (std::filesystem::is_directory(status)) {
      dirs.push_back(it->path().string());
    } else if (std::filesystem::is_regular_file(status)) {
      sync_file(it->path().string().c_str());
    }
    // Symlinks and special files carry no data blocks of their own; the fsync
    // of their parent directory persists the entry.
  }
  if (ec) {
    LogVSQL(WARNING_LEVEL,
            "Could not walk expansion tree to fsync: %s (error: %s)",
            expanded_path.c_str(), ec.message().c_str());
  }

  // Sync directories bottom-up (leaf -> root). recursive_directory_iterator
  // emits parents before children, so walk `dirs` in reverse to reach the
  // deepest extracted subdirectory first, then the expansion dir and its
  // ancestors up to the datadir. Each level's entry only becomes durable once
  // its parent is synced, and syncing child-before-parent means a crash partway
  // through this pass can never leave a parent entry pointing at a
  // not-yet-durable child.
  for (auto it = dirs.rbegin(); it != dirs.rend(); ++it) {
    sync_directory(it->c_str());
  }
  sync_directory(expanded_path.c_str());
  sync_directory(name_dir.c_str());
  sync_directory(base_path.c_str());
  sync_directory(mysql_real_data_home);
}
#else   // _WIN32
// TODO(villagesql-windows): Sync extension file contents to disk.
static void sync_expanded_tree(const std::string &, const std::string &,
                               const std::string &) {}
static void sync_directory(const char *) {}
#endif  // _WIN32

std::string get_extension_so_path(const std::string &extension_name,
                                  const std::string &sha256) {
  // Construct path:
  // {datadir}/.veb_expansion_cache/{name}/{sha256}/lib/{name}.so
  std::string expanded_base = get_expansion_cache_base_path();
  if (expanded_base.empty()) {
    return "";
  }

  char path_buf[FN_REFLEN];

  // .veb_expansion_cache/{name}/
  fn_format(path_buf, extension_name.c_str(), expanded_base.c_str(), "", 0);
  std::string name_dir(path_buf);

  // .veb_expansion_cache/{name}/{sha256}/
  fn_format(path_buf, sha256.c_str(), name_dir.c_str(), "", 0);
  std::string sha_dir(path_buf);

  // .veb_expansion_cache/{name}/{sha256}/lib/
  fn_format(path_buf, "lib", sha_dir.c_str(), "", 0);
  std::string lib_dir(path_buf);

  // TODO(villagesql-windows): should be .dll on windows.
  // .veb_expansion_cache/{name}/{sha256}/lib/{name}.so
  std::string so_filename = extension_name + ".so";
  fn_format(path_buf, so_filename.c_str(), lib_dir.c_str(), "", 0);

  return std::string(path_buf);
}

// Expansion cache layout, shared by the helpers below:
//
//   {datadir}/.veb_expansion_cache/{name}/
//     .tmp.{sha256}/    extraction in progress
//     {sha256}/         committed expansion, holding lib/{name}.so
//
// The rename of .tmp.{sha256}/ onto {sha256}/ is the commit, and the only way
// {sha256}/ is ever created.

// Prefix marking a staging directory within {name}/.
static constexpr const char *kStagingPrefix = ".tmp.";

// True when an entry name begins with the staging prefix, marking it as
// expansion scratch rather than a completed {sha256} expansion.
static bool is_staging_dir_name(const std::string &entry_name) {
  return entry_name.starts_with(kStagingPrefix);
}

// Path of the staging directory used to build {name_dir}/{sha256}.
//
// Because datadir belongs to one server, sha256 is sufficient. Presence of a
// staging directory indicates a crash.
static std::string make_staging_path(const std::string &name_dir,
                                     const std::string &sha256) {
  std::string staging_name = std::string(kStagingPrefix) + sha256;
  char path_buf[FN_REFLEN];
  fn_format(path_buf, staging_name.c_str(), name_dir.c_str(), "", 0);
  return std::string(path_buf);
}

// True when the expansion cache holds a .so we can hand to dlopen: it exists,
// it is a regular file, and it is not empty.
//
// Only emptiness is detectable here; a partially written but non-empty .so is
// indistinguishable from a good one without hashing it, and dlopen rejects it.
//
// Note that incomplete expansion is handled separately via rename.
static bool expanded_so_is_usable(const std::string &so_path) {
  MY_STAT so_stat;
  if (!my_stat(so_path.c_str(), &so_stat, MYF(0))) return false;
  if (!MY_S_ISREG(so_stat.st_mode)) return false;
  return so_stat.st_size > 0;
}

bool ResolveTargetSoPath(const std::string &extension_name,
                         const std::string &target_version,
                         std::string *resolved_sha, std::string *so_path,
                         std::string *error_message) {
  ResolvedVeb veb;
  if (resolve_veb(extension_name, target_version, veb, *error_message) !=
      VebResolveStatus::kFound) {
    return true;
  }

  std::string expanded_path;
  if (expand_veb_to_directory(extension_name, veb, expanded_path,
                              *resolved_sha)) {
    char msg[512];
    snprintf(msg, sizeof(msg),
             "Cannot resolve target VEB for '%s' version '%s'",
             extension_name.c_str(), target_version.c_str());
    *error_message = msg;
    return true;
  }

  *so_path = get_extension_so_path(extension_name, *resolved_sha);
  if (so_path->empty()) {
    char msg[512];
    snprintf(msg, sizeof(msg), "Failed to construct .so path for '%s'",
             extension_name.c_str());
    *error_message = msg;
    return true;
  }
  return false;
}

// Helper to format error messages like "manifest.json" inside "foo.veb"
static void format_archive_file_path(char *buffer, size_t buffer_size,
                                     const char *filename,
                                     const char *archive_name) {
  snprintf(buffer, buffer_size, "\"%s\" inside \"%s\"", filename, archive_name);
}

// Owning handles for libarchive readers and writers.
using ArchiveReader =
    std::unique_ptr<struct archive, decltype(&archive_read_free)>;
using ArchiveWriter =
    std::unique_ptr<struct archive, decltype(&archive_write_free)>;

// printf-style formatting for messages returned through error_message
// out-params. The result is cut at MYSQL_ERRMSG_SIZE, the most that
// villagesql_error() keeps anyway.
static std::string format_message(const char *format, ...)
    MY_ATTRIBUTE((format(printf, 1, 2)));

static std::string format_message(const char *format, ...) {
  char buffer[MYSQL_ERRMSG_SIZE];
  va_list args;
  va_start(args, format);
  vsnprintf(buffer, sizeof(buffer), format, args);
  va_end(args);
  return std::string(buffer);
}

// ASCII-only character classes. std::isalnum and std::isalpha depend on the
// locale and can accept bytes above 0x7f, which must never reach a path.
static bool is_ascii_alpha(char c) {
  return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
}

static bool is_ascii_alnum(char c) {
  return is_ascii_alpha(c) || (c >= '0' && c <= '9');
}

bool check_extension_name(std::string_view name, std::string &error_message) {
  // Clone takes the name from the donor, so it can hold any byte. Cut it
  // before quoting it.
  const std::string name_str = truncate_for_message(name, 64);
  if (name.empty()) {
    error_message = "Extension name cannot be empty";
    return true;
  }

  if (name.length() > 64) {
    error_message = format_message(
        "Extension name '%s' exceeds maximum length of 64 characters",
        name_str.c_str());
    return true;
  }

  if (!is_ascii_alpha(name.front())) {
    error_message = format_message(
        "Extension name '%s' must start with a letter", name_str.c_str());
    return true;
  }

  if (!is_ascii_alnum(name.back())) {
    error_message =
        format_message("Extension name '%s' must end with a letter or digit",
                       name_str.c_str());
    return true;
  }

  for (char c : name) {
    if (!is_ascii_alnum(c) && c != '_' && c != '-') {
      // Quote the character only when it is printable ASCII.
      if (c >= ' ' && c <= '~') {
        error_message = format_message(
            "Extension name '%s' contains invalid character '%c' "
            "(only letters, digits, underscore, and hyphen allowed)",
            name_str.c_str(), c);
      } else {
        error_message = format_message(
            "Extension name '%s' contains an invalid character "
            "(only letters, digits, underscore, and hyphen allowed)",
            name_str.c_str());
      }
      return true;
    }
  }
  return false;
}

bool check_extension_version(std::string_view version,
                             std::string &error_message) {
  // An invalid version can hold any byte, so cut it before quoting it.
  const std::string shown = truncate_for_message(version, 64);
  if (version.empty()) {
    error_message = "Extension version cannot be empty";
    return true;
  }

  // Check the characters first. Once they are all ASCII, the length in bytes
  // below is also the length in characters.
  for (char c : version) {
    if (!is_ascii_alnum(c) && c != '.' && c != '_' && c != '+' && c != '-') {
      error_message = format_message(
          "Extension version '%s' contains an invalid character (only "
          "letters, digits, '.', '_', '+' and '-' allowed)",
          shown.c_str());
      return true;
    }
  }

  if (!is_ascii_alnum(version.front()) || !is_ascii_alnum(version.back())) {
    error_message = format_message(
        "Extension version '%s' must start and end with a letter or digit",
        shown.c_str());
    return true;
  }

  // 64 is the width of villagesql.extensions.extension_version.
  if (version.length() > 64) {
    error_message = format_message(
        "Extension version '%s' exceeds maximum length of 64 characters",
        shown.c_str());
    return true;
  }
  return false;
}

// Full path of a file within veb_dir, or empty on error.
static std::string get_veb_path(const std::string &filename) {
  char path_buffer[FN_REFLEN];
  char dir_buffer[FN_REFLEN];

  // Use the configured VEB directory
  strncpy(dir_buffer, opt_veb_dir, FN_REFLEN - 1);
  dir_buffer[FN_REFLEN - 1] = '\0';

  // Construct the full file path
  if (fn_format(path_buffer, filename.c_str(), dir_buffer, "",
                MY_RELATIVE_PATH | MY_UNPACK_FILENAME | MY_SAFE_PATH)) {
    return std::string(path_buffer);
  }

  LogVSQL(ERROR_LEVEL, "Failed to format VEB path for %s", filename.c_str());
  return "";
}

// Where a .veb file sits in veb_dir.
enum class VebLayout {
  // {name}.veb
  kPlainFile,
  // {name}-{version}.veb
  kVersionedFile,
  // {name}/{version}/{name}.veb
  kVersionDir,
};

// The path of an extension's .veb file relative to veb_dir. The version is
// ignored for kPlainFile.
static std::string make_veb_relpath(const std::string &name,
                                    const std::string &version,
                                    VebLayout layout) {
  constexpr std::string_view kExtension = ".veb";

  // Reserve enough for the longest layout, so the appends below do not
  // reallocate.
  std::string relpath;
  relpath.reserve(2 * name.size() + version.size() + 2 + kExtension.size());
  relpath += name;
  switch (layout) {
    case VebLayout::kPlainFile:
      break;
    case VebLayout::kVersionedFile:
      relpath += '-';
      relpath += version;
      break;
    case VebLayout::kVersionDir:
      relpath += FN_LIBCHAR;
      relpath += version;
      relpath += FN_LIBCHAR;
      relpath += name;
      break;
  }
  relpath += kExtension;
  return relpath;
}

// Fills veb with the path and display name of a file in veb_dir. Returns false
// if the file exists.
static bool locate_veb_file(const std::string &relpath, ResolvedVeb &veb) {
  std::string path = get_veb_path(relpath);
  if (path.empty()) return true;

  MY_STAT file_stat;
  if (my_stat(path.c_str(), &file_stat, MYF(0)) == nullptr) return true;
  if (!MY_S_ISREG(file_stat.st_mode)) return true;

  veb.path = std::move(path);
  veb.display_name = relpath;
  return false;
}

static VebResolveStatus multiple_versions_error(const std::string &name,
                                                const std::string &dir,
                                                std::string &error_message) {
  error_message = format_message(
      "Multiple versions of extension '%s' found in '%s'; specify a version "
      "with INSTALL EXTENSION %s VERSION 'x.y.z'",
      name.c_str(), dir.c_str(), name.c_str());
  return VebResolveStatus::kError;
}

// Collect the versions that have a {name}/{version}/{name}.veb. A missing
// {name} directory is not an error. Returns true on error.
static bool scan_version_dirs(const std::string &name,
                              std::vector<std::string> &versions,
                              std::string &error_message) {
  const std::filesystem::path name_dir =
      std::filesystem::path(opt_veb_dir) / name;
  std::error_code ec;
  if (!std::filesystem::is_directory(name_dir, ec)) return false;

  std::filesystem::directory_iterator it(name_dir, ec);
  if (ec) {
    error_message = format_message("Cannot open VEB directory '%s'",
                                   name_dir.string().c_str());
    return true;
  }

  const std::string veb_filename = name + ".veb";
  for (const std::filesystem::directory_iterator end; it != end;
       it.increment(ec)) {
    const std::string version = it->path().filename().string();
    // Skip anything that could not have been built from a version.
    std::string unused;
    if (check_extension_version(version, unused)) continue;
    if (!std::filesystem::is_regular_file(it->path() / veb_filename, ec)) {
      continue;
    }
    versions.push_back(version);
  }
  return false;
}

// Find an extension's file when no version was given. Uses the only
// {name}/{version}/{name}.veb if there is one. Otherwise falls back to the
// older layouts: {name}.veb, else the only {name}-{version}.veb. Sets
// version and layout to what was found.
static VebResolveStatus find_veb_version(const std::string &name,
                                         std::string &version,
                                         VebLayout &layout,
                                         std::string &error_message) {
  std::vector<std::string> dir_versions;
  if (scan_version_dirs(name, dir_versions, error_message)) {
    return VebResolveStatus::kError;
  }

  if (dir_versions.size() > 1) {
    return multiple_versions_error(
        name, (std::filesystem::path(opt_veb_dir) / name).string(),
        error_message);
  }

  if (dir_versions.size() == 1) {
    version = dir_versions[0];
    layout = VebLayout::kVersionDir;
    return VebResolveStatus::kFound;
  }

  std::string veb_dir(opt_veb_dir);
  std::string prefix = name + "-";
  std::string suffix = ".veb";
  std::string unversioned = make_veb_relpath(name, "", VebLayout::kPlainFile);

  std::error_code ec;
  std::filesystem::directory_iterator it(veb_dir, ec);
  if (ec) {
    error_message =
        format_message("Cannot open VEB directory '%s'", veb_dir.c_str());
    return VebResolveStatus::kError;
  }

  std::vector<std::string> found_versions;
  bool found_unversioned = false;
  for (const std::filesystem::directory_iterator end; it != end;
       it.increment(ec)) {
    std::string filename = it->path().filename().string();
    if (filename == unversioned) {
      found_unversioned = true;
      continue;
    }

    if (filename.size() > prefix.size() + suffix.size() &&
        filename.starts_with(prefix) && filename.ends_with(suffix)) {
      found_versions.push_back(filename.substr(
          prefix.size(), filename.size() - prefix.size() - suffix.size()));
    }
  }

  if (found_unversioned) {
    version.clear();
    layout = VebLayout::kPlainFile;
    return VebResolveStatus::kFound;
  }

  if (found_versions.size() > 1) {
    return multiple_versions_error(name, veb_dir, error_message);
  }

  if (found_versions.size() == 1) {
    version = found_versions[0];
    layout = VebLayout::kVersionedFile;
    return VebResolveStatus::kFound;
  }

  error_message = format_message("No VEB file found for extension '%s' in '%s'",
                                 name.c_str(), veb_dir.c_str());
  return VebResolveStatus::kNotFound;
}

bool calculate_file_sha256(const std::string &filepath, std::string &hash_hex) {
  // Read entire file into memory
  std::ifstream file(filepath, std::ios::binary);
  if (!file.is_open()) {
    LogVSQL(ERROR_LEVEL, "Failed to open file for SHA256: %s",
            filepath.c_str());
    return true;
  }

  std::string content((std::istreambuf_iterator<char>(file)),
                      std::istreambuf_iterator<char>());
  file.close();

  // Calculate SHA256 hash
  unsigned char hash[SHA256_DIGEST_LENGTH];  // 32 bytes
  SHA_EVP256(reinterpret_cast<const unsigned char *>(content.data()),
             content.size(), hash);

  // Convert to hex string
  char hex_str[65];  // 64 hex chars + null terminator
  for (int i = 0; i < SHA256_DIGEST_LENGTH; i++) {
    snprintf(&hex_str[i * 2], 3, "%02x", hash[i]);
  }
  hash_hex = std::string(hex_str);

  return false;
}

// Read manifest.json from a .veb file and return its "name" and "version".
// Opens the tar archive using libarchive and parses manifest.json using
// RapidJSON. Returns false on success; otherwise returns true and writes the
// reason to error_message.
static bool read_veb_manifest(const ResolvedVeb &veb,
                              std::string &manifest_name,
                              std::string &manifest_version,
                              std::string &error_message) {
  const char *veb_filename = veb.display_name.c_str();
  LogVSQL(INFORMATION_LEVEL, "Loading VEB manifest from '%s'", veb_filename);

  // Open archive for reading
  ArchiveReader a(archive_read_new(), &archive_read_free);
  if (!a) {
    error_message = "Failed to initialize archive reader";
    return true;
  }

  archive_read_support_filter_all(a.get());
  archive_read_support_format_tar(a.get());

  int r = archive_read_open_filename(a.get(), veb.path.c_str(), 10240);
  if (r != ARCHIVE_OK) {
    error_message = format_message("Cannot open VEB file '%s': %s",
                                   veb_filename, archive_error_string(a.get()));
    return true;
  }

  // Search for manifest.json in the archive
  bool manifest_found = false;
  std::string manifest_content;
  struct archive_entry *entry;

  while (archive_read_next_header(a.get(), &entry) == ARCHIVE_OK) {
    const char *pathname = archive_entry_pathname(entry);

    if (strcmp(pathname, "manifest.json") == 0) {
      manifest_found = true;
      int64_t size = archive_entry_size(entry);
      manifest_content.resize(size);

      ssize_t bytes_read =
          archive_read_data(a.get(), &manifest_content[0], size);

      if (bytes_read < 0 || bytes_read != size) {
        char error_path[512];
        format_archive_file_path(error_path, sizeof(error_path),
                                 "manifest.json", veb_filename);
        if (bytes_read < 0) {
          error_message = format_message("Failed to read %s", error_path);
        } else {
          error_message = format_message("Incomplete read of %s", error_path);
        }
        return true;
      }
      break;
    }
    archive_read_data_skip(a.get());
  }

  if (!manifest_found) {
    error_message = format_message("manifest.json not found in VEB file '%s'",
                                   veb_filename);
    return true;
  }

  // Parse JSON manifest
  // Reject invalid UTF-8, since the name and version end up in messages and
  // system tables.
  rapidjson::Document manifest;
  manifest.Parse<rapidjson::kParseValidateEncodingFlag>(
      manifest_content.c_str());

  if (manifest.HasParseError()) {
    error_message = format_message(
        "Failed to parse manifest.json in '%s': %s at offset %zu", veb_filename,
        rapidjson::GetParseError_En(manifest.GetParseError()),
        manifest.GetErrorOffset());
    return true;
  }

  // Extract version field
  if (!manifest.IsObject() || !manifest.HasMember("version")) {
    error_message = format_message(
        "manifest.json in '%s' missing 'version' field", veb_filename);
    return true;
  }

  const rapidjson::Value &version_value = manifest["version"];
  if (!version_value.IsString()) {
    error_message = "'version' field in manifest.json must be a string";
    return true;
  }

  // Validate name field
  if (!manifest.HasMember("name")) {
    error_message = format_message("manifest.json in '%s' missing 'name' field",
                                   veb_filename);
    return true;
  }

  const rapidjson::Value &name_value = manifest["name"];
  if (!name_value.IsString()) {
    error_message = "'name' field in manifest.json must be a string";
    return true;
  }

  manifest_name = name_value.GetString();
  manifest_version = version_value.GetString();
  return false;
}

VebResolveStatus resolve_veb(const std::string &name,
                             const std::string &version, ResolvedVeb &resolved,
                             std::string &error_message) {
  // The name becomes part of a path. Callers that take it from SQL have
  // already checked it, but clone takes it from the donor.
  if (check_extension_name(name, error_message)) {
    return VebResolveStatus::kError;
  }

  ResolvedVeb veb;

  // A version that is not safe in a path is never used to build one.
  std::string unused;
  const bool version_is_safe =
      !version.empty() && !check_extension_version(version, unused);

  const std::string plain_relpath =
      make_veb_relpath(name, "", VebLayout::kPlainFile);
  const std::string wanted_relpath =
      version_is_safe ? make_veb_relpath(name, version, VebLayout::kVersionDir)
                      : "";

  // Says why only {name}.veb is tried for an unsafe version, such as one
  // stored before versions were checked.
  const std::string unsafe_version_note =
      version.empty() || version_is_safe
          ? ""
          : format_message(
                "VEB file not found for extension '%s' version '%s': the "
                "version is no longer allowed in a VEB path, so the file "
                "must be named %s",
                name.c_str(), truncate_for_message(version, 64).c_str(),
                plain_relpath.c_str());

  // The version the file must have. Empty when no version was requested and
  // the file is {name}.veb, in which case any manifest version is accepted.
  std::string expected_version = version;

  VebLayout layout = VebLayout::kPlainFile;

  if (version.empty()) {
    std::string found_version;
    VebResolveStatus status =
        find_veb_version(name, found_version, layout, error_message);
    if (status != VebResolveStatus::kFound) return status;
    const std::string relpath = make_veb_relpath(name, found_version, layout);
    if (locate_veb_file(relpath, veb)) {
      // The file was removed after the directory scan.
      error_message = format_message("VEB file not found: %s", relpath.c_str());
      return VebResolveStatus::kNotFound;
    }
    expected_version = found_version;
  } else if (version_is_safe && !locate_veb_file(wanted_relpath, veb)) {
    layout = VebLayout::kVersionDir;
  } else if (version_is_safe &&
             !locate_veb_file(
                 make_veb_relpath(name, version, VebLayout::kVersionedFile),
                 veb)) {
    layout = VebLayout::kVersionedFile;
  } else if (locate_veb_file(plain_relpath, veb)) {
    error_message = version_is_safe ? format_message("VEB file not found: %s",
                                                     wanted_relpath.c_str())
                                    : unsafe_version_note;
    return VebResolveStatus::kNotFound;
  }

  std::string manifest_name;
  std::string manifest_version;
  if (read_veb_manifest(veb, manifest_name, manifest_version, error_message)) {
    return VebResolveStatus::kError;
  }

  // The manifest can hold anything, so cut its values before quoting them.
  const std::string shown_manifest_version =
      truncate_for_message(manifest_version, 64);

  if (!expected_version.empty() && manifest_version != expected_version) {
    // When the version is in the path, a mismatch means a misplaced file
    // rather than a missing one.
    if (layout != VebLayout::kPlainFile) {
      error_message = format_message(
          "Version mismatch in '%s': %s says '%s' but manifest says '%s'",
          veb.display_name.c_str(),
          layout == VebLayout::kVersionDir ? "directory" : "filename",
          expected_version.c_str(), shown_manifest_version.c_str());
      return VebResolveStatus::kError;
    }
    // {name}.veb holds some other version, so the requested one is missing.
    error_message =
        version_is_safe
            ? format_message("VEB file not found: %s (%s has version '%s')",
                             wanted_relpath.c_str(), veb.display_name.c_str(),
                             shown_manifest_version.c_str())
            : format_message("%s, which has version '%s'",
                             unsafe_version_note.c_str(),
                             shown_manifest_version.c_str());
    return VebResolveStatus::kNotFound;
  }

  // TODO(villagesql-general): Consider relaxing this requirement to allow VEB
  // filename to differ from manifest name.
  // Validate manifest name matches expected extension name (VEB basename)
  if (manifest_name != name) {
    error_message = format_message(
        "Manifest name '%s' does not match VEB basename '%s'",
        truncate_for_message(manifest_name, 64).c_str(), name.c_str());
    return VebResolveStatus::kError;
  }

  veb.version = std::move(manifest_version);
  LogVSQL(INFORMATION_LEVEL, "Extension '%s' has version '%s' in '%s'",
          name.c_str(), veb.version.c_str(), veb.display_name.c_str());

  // TODO(villagesql-general): Raise this to a warning once everything that
  // writes VEB files uses the new layout, then remove the old layouts.
  std::string unused_error;
  if (layout != VebLayout::kVersionDir &&
      !check_extension_version(veb.version, unused_error)) {
    LogVSQL(
        INFORMATION_LEVEL,
        "VEB file '%s' uses a deprecated layout; move it to '%s'",
        veb.display_name.c_str(),
        make_veb_relpath(name, veb.version, VebLayout::kVersionDir).c_str());
  }
  resolved = std::move(veb);
  return VebResolveStatus::kFound;
}

bool expand_veb_to_directory(const std::string &name, const ResolvedVeb &veb,
                             std::string &expanded_path,
                             std::string &sha256_hash) {
  // Note: resolve_veb() has already checked the name.
  LogVSQL(INFORMATION_LEVEL, "Expanding VEB for extension '%s'", name.c_str());

  const std::string &veb_filename = veb.display_name;
  const std::string &full_veb_path = veb.path;

  // The file can be removed after resolve_veb() found it.
  MY_STAT veb_stat;
  if (!my_stat(full_veb_path.c_str(), &veb_stat, MYF(0))) {
    villagesql_error("VEB file not found: %s", MYF(0), veb_filename.c_str());
    return true;
  }

  // Calculate SHA256 of VEB file
  if (calculate_file_sha256(full_veb_path, sha256_hash)) {
    villagesql_error("Failed to calculate SHA256 for '%s'", MYF(0),
                     veb_filename.c_str());
    return true;
  }

  // Construct expansion path: {datadir}/.veb_expansion_cache/{name}/{sha256}/
  std::string base_path = get_expansion_cache_base_path();

  char name_dir_buf[FN_REFLEN];
  fn_format(name_dir_buf, name.c_str(), base_path.c_str(), "", 0);
  std::string name_dir(name_dir_buf);

  char expanded_path_buf[FN_REFLEN];
  fn_format(expanded_path_buf, sha256_hash.c_str(), name_dir.c_str(), "", 0);
  expanded_path = expanded_path_buf;

  LogVSQL(INFORMATION_LEVEL, "Expansion path: %s", expanded_path.c_str());

  // Check if already expanded with this SHA256.
  //
  // An unusable .so here means a VEB that had none (published below, then
  // rejected), a cache predating rename-to-commit, or damage after the fact.
  // (Mid-expansion crash leaving .tmp.{sha256}/ is handled later). Nothing
  // is removed until a complete replacement is staged and durable below.
  MY_STAT dir_stat;
  bool stale_expansion = false;
  if (my_stat(expanded_path.c_str(), &dir_stat, MYF(0)) &&
      MY_S_ISDIR(dir_stat.st_mode)) {
    std::string cached_so = get_extension_so_path(name, sha256_hash);
    if (cached_so.empty()) {
      villagesql_error("Failed to construct .so path for extension '%s'",
                       MYF(0), name.c_str());
      return true;
    }

    if (expanded_so_is_usable(cached_so)) {
      LogVSQL(INFORMATION_LEVEL,
              "Extension '%s' already expanded at %s, skipping extraction",
              name.c_str(), expanded_path.c_str());
      return false;  // Already expanded, success
    }

    LogVSQL(WARNING_LEVEL,
            "Extension '%s' expansion at %s has no usable .so at %s; "
            "re-expanding from the VEB",
            name.c_str(), expanded_path.c_str(), cached_so.c_str());
    stale_expansion = true;
  }

  // Create directory structure: .veb_expansion_cache/,
  // .veb_expansion_cache/{name}/, .veb_expansion_cache/{name}/{sha256}/ Create
  // .veb_expansion_cache/ if needed
  // TODO(villagesql-windows): On Windows, dotfiles aren't hidden by default.
  // After creating .veb_expansion_cache/, set the hidden attribute
  // (e.g., SetFileAttributes with FILE_ATTRIBUTE_HIDDEN).
  if (!my_stat(base_path.c_str(), &dir_stat, MYF(0))) {
    if (my_mkdir(base_path.c_str(), 0755, MYF(0)) != 0) {
      villagesql_error("Failed to create .veb_expansion_cache directory: %s",
                       MYF(0), base_path.c_str());
      return true;
    }
    LogVSQL(INFORMATION_LEVEL, "Created .veb_expansion_cache directory");
  }

  // Create .veb_expansion_cache/{name}/ if needed
  if (!my_stat(name_dir.c_str(), &dir_stat, MYF(0))) {
    if (my_mkdir(name_dir.c_str(), 0755, MYF(0)) != 0) {
      villagesql_error("Failed to create extension directory for '%s'", MYF(0),
                       name.c_str());
      return true;
    }
    LogVSQL(INFORMATION_LEVEL, "Created directory: %s", name_dir.c_str());
  }

  // Extract into .veb_expansion_cache/{name}/.tmp.{sha256}/ and rename it to
  // {sha256}/ only once the whole tree is on stable storage.
  std::string staging_path = make_staging_path(name_dir, sha256_hash);

  // Any staging directory still here is from a crash during an earlier
  // expansion, so reclaim it.
  std::error_code ec;
  std::filesystem::remove_all(staging_path, ec);

  // Check the outcome, rather than remove_all's return. All that matters here
  // is that the path is clear for the mkdir below.
  if (my_stat(staging_path.c_str(), &dir_stat, MYF(0))) {
    villagesql_error("Failed to remove stale staging directory '%s': %s",
                     MYF(0), staging_path.c_str(),
                     ec ? ec.message().c_str() : "still present after removal");
    return true;
  }

  if (my_mkdir(staging_path.c_str(), 0755, MYF(0)) != 0) {
    villagesql_error("Failed to create staging expansion directory for '%s'",
                     MYF(0), name.c_str());
    return true;
  }

  // On any failure from here, discard the staging directory. Any existing
  // {sha256} expansion is untouched. Released once the tree is published.
  auto discard_staging = create_scope_guard([&staging_path, &name_dir]() {
    LogVSQL(INFORMATION_LEVEL, "Cleaning up failed expansion at: %s",
            staging_path.c_str());
    std::error_code cleanup_ec;
    std::filesystem::remove_all(staging_path, cleanup_ec);
    if (cleanup_ec) {
      LogVSQL(WARNING_LEVEL,
              "Failed to clean up staging directory: %s (error: %s)",
              staging_path.c_str(), cleanup_ec.message().c_str());
    }

    // Drop the {name} directory too if this expansion created it and nothing
    // else is in it. remove() only takes an empty directory, so a surviving
    // expansion keeps it. Since that is the ordinary outcome, the error is
    // ignored.
    std::filesystem::remove(name_dir, cleanup_ec);
  });

  // Extract archive to expansion directory using libarchive.
  ArchiveReader a(archive_read_new(), &archive_read_free);
  ArchiveWriter ext(archive_write_disk_new(), &archive_write_free);

  if (!a || !ext) {
    villagesql_error("Failed to initialize archive handlers", MYF(0));
    return true;
  }

  archive_read_support_filter_all(a.get());
  archive_read_support_format_tar(a.get());
  // Note: We intentionally do NOT use ARCHIVE_EXTRACT_SECURE_SYMLINKS here.
  // That flag prevents extraction when the destination path traverses any
  // symlink in the filesystem, which breaks legitimate setups like tmpfs
  // (used by mysql-test-run.pl --mem). We manually validate symlink targets
  // within the archive in the loop below, which addresses the actual
  // security concern of malicious symlinks in VEB content.
  archive_write_disk_set_options(
      ext.get(), ARCHIVE_EXTRACT_TIME | ARCHIVE_EXTRACT_PERM |
                     ARCHIVE_EXTRACT_FFLAGS | ARCHIVE_EXTRACT_SECURE_NODOTDOT);

  int r = archive_read_open_filename(a.get(), full_veb_path.c_str(), 10240);
  if (r != ARCHIVE_OK) {
    villagesql_error("Failed to open VEB archive '%s': %s", MYF(0),
                     veb_filename.c_str(), archive_error_string(a.get()));
    return true;
  }

  // Extract all files
  bool extraction_error = false;
  struct archive_entry *entry;

  while ((r = archive_read_next_header(a.get(), &entry)) == ARCHIVE_OK) {
    // Copied, since archive_entry_set_pathname() below frees the original.
    const char *entry_pathname = archive_entry_pathname(entry);
    const std::string current_file_name =
        entry_pathname != nullptr ? entry_pathname : "";
    const char *current_file = current_file_name.c_str();

    // Validate file path (prevent directory traversal attacks)
    // Attack scenario: Archive contains "../../../etc/cron.d/evil" which would
    // write outside the extraction directory. This check prevents such paths.
    // Note: ARCHIVE_EXTRACT_SECURE_NODOTDOT also helps, but we double-check
    // here.
    if (strstr(current_file, "../") != nullptr || current_file[0] == '/') {
      villagesql_error("Suspicious file path in VEB: '%s'", MYF(0),
                       current_file);
      extraction_error = true;
      break;
    }

    // Validate symlink targets to prevent directory escape attacks
    // Attack scenario: Archive contains a symlink at "lib/plugin.so" pointing
    // to
    // "../../system/important_file". When extracted and later deleted during
    // uninstall, we might delete files outside the extraction directory.
    // Even though my_delete() doesn't follow symlinks when deleting, we block
    // dangerous symlinks as defense-in-depth.
    if (archive_entry_filetype(entry) == AE_IFLNK) {
      const char *link_target = archive_entry_symlink(entry);
      if (link_target) {
        // Reject absolute symlinks
        if (link_target[0] == '/') {
          villagesql_error(
              "VEB contains symlink '%s' with absolute target: '%s'", MYF(0),
              current_file, link_target);
          extraction_error = true;
          break;
        }

        // Compute the resolved path of the symlink target
        // Strategy: combine symlink location with target, then normalize
        // Example: symlink at "subdir/link" → "../../etc/passwd"
        //          combined: "subdir/../../etc/passwd"
        //          normalized: "../etc/passwd" (escapes!)

        // Get directory containing the symlink
        char link_dir[FN_REFLEN];
        size_t result_len = 0;
        size_t dir_len = dirname_part(link_dir, current_file, &result_len);
        link_dir[dir_len] = '\0';

        // Combine symlink directory with target
        char combined_path[FN_REFLEN];
        fn_format(combined_path, link_target, link_dir, "", 0);

        // Normalize to collapse ".." sequences
        char normalized_path[FN_REFLEN];
        cleanup_dirname(normalized_path, combined_path);

        // Check if normalized path escapes (starts with ".." or "/")
        if (normalized_path[0] == '/' ||
            (normalized_path[0] == '.' && normalized_path[1] == '.')) {
          villagesql_error(
              "VEB contains symlink '%s' pointing outside extraction directory "
              "(target: '%s', resolves to: '%s')",
              MYF(0), current_file, link_target, normalized_path);
          extraction_error = true;
          break;
        }
      }
    }

    // Construct target path: staging_path + current_file
    // Use fn_format with MY_RELATIVE_PATH to prepend directory to relative
    // paths.
    // current_file may contain subdirectories (e.g., "lib/simple_udf.so")
    char target_path_buf[FN_REFLEN];
    if (!fn_format(target_path_buf, current_file, staging_path.c_str(), "",
                   MY_RELATIVE_PATH | MY_SAFE_PATH)) {
      // fn_format returns nullptr if path is too long (>512 bytes total or >256
      // bytes filename)
      villagesql_error("Path or filename too long for extraction: %s/%s",
                       MYF(0), staging_path.c_str(), current_file);
      extraction_error = true;
      break;
    }
    archive_entry_set_pathname(entry, target_path_buf);

    // Write header
    r = archive_write_header(ext.get(), entry);
    if (r != ARCHIVE_OK) {
      villagesql_error("Failed to write header for '%s': %s", MYF(0),
                       current_file, archive_error_string(ext.get()));
      extraction_error = true;
      break;
    }

    // Copy data if it's a regular file
    if (archive_entry_size(entry) > 0) {
      const void *buff;
      size_t size;
      int64_t offset;

      while ((r = archive_read_data_block(a.get(), &buff, &size, &offset)) ==
             ARCHIVE_OK) {
        r = archive_write_data_block(ext.get(), buff, size, offset);
        if (r != ARCHIVE_OK) {
          villagesql_error("Failed to write data for '%s': %s", MYF(0),
                           current_file, archive_error_string(ext.get()));
          extraction_error = true;
          break;
        }
      }

      if (extraction_error) break;

      // Anything but EOF means the entry's data could not be read in full,
      // e.g. a truncated VEB.
      if (r != ARCHIVE_EOF) {
        villagesql_error("Failed to read data for '%s': %s", MYF(0),
                         current_file, archive_error_string(a.get()));
        extraction_error = true;
        break;
      }
    }

    // Finish the entry
    r = archive_write_finish_entry(ext.get());
    if (r != ARCHIVE_OK) {
      villagesql_error("Failed to finish entry for '%s': %s", MYF(0),
                       current_file, archive_error_string(ext.get()));
      extraction_error = true;
      break;
    }
  }

  // The header loop ends at EOF only once the whole archive has been read.
  if (!extraction_error && r != ARCHIVE_EOF) {
    villagesql_error("Failed to read VEB archive '%s': %s", MYF(0),
                     veb_filename.c_str(), archive_error_string(a.get()));
    extraction_error = true;
  }

  // Close both archives now. Closing the writer applies the deferred directory
  // metadata, which has to land before the tree is synced and published.
  a.reset();
  ext.reset();

  // Force the failure path with a fully staged tree on disk.
  DBUG_EXECUTE_IF("villagesql_veb_fail_extraction", extraction_error = true;);

  if (extraction_error) {
    villagesql_error("VEB expansion failed for '%s'", MYF(0), name.c_str());
    return true;
  }

  // Extraction wrote everything through the page cache only; force it to stable
  // storage before the tree becomes reachable under its final name, so the
  // rename below can only ever publish a complete expansion.
  sync_expanded_tree(staging_path, name_dir, base_path);

  // Publish the staged tree. Removing a stale expansion is safe at this point
  // in a way it would not have been up front: a complete, durable replacement
  // already exists, so the worst a crash in the gap can do is leave no
  // {sha256} directory at all, which the next expansion rebuilds.
  if (stale_expansion) {
    // As above, discard remove_all's return. The rename below only needs the
    // destination gone.
    std::filesystem::remove_all(expanded_path, ec);
    if (my_stat(expanded_path.c_str(), &dir_stat, MYF(0))) {
      villagesql_error(
          "Failed to replace stale expansion '%s': %s", MYF(0),
          expanded_path.c_str(),
          ec ? ec.message().c_str() : "still present after removal");
      return true;
    }
  }

  if (my_rename(staging_path.c_str(), expanded_path.c_str(), MYF(0)) != 0) {
    villagesql_error("Failed to publish expansion for '%s' as '%s'", MYF(0),
                     name.c_str(), expanded_path.c_str());
    return true;
  }
  discard_staging.release();

  // The rename is durable only once the directory holding it is synced.
  sync_directory(name_dir.c_str());

  // This tree was just built from the VEB, so a .so still missing from it is
  // one the VEB does not carry. Make that explicit so callers can then treat a
  // successful expansion as holding a loadable .so.
  std::string published_so = get_extension_so_path(name, sha256_hash);
  if (published_so.empty() || !expanded_so_is_usable(published_so)) {
    villagesql_error("VEB for '%s' contains no usable 'lib/%s.so'", MYF(0),
                     name.c_str(), name.c_str());
    return true;
  }

  // If a stale expansion was found, it has been repaired. Count it now.
  if (stale_expansion) {
    metrics::g_veb_cache_repaired.fetch_add(1, std::memory_order_relaxed);
  }

  LogVSQL(INFORMATION_LEVEL, "Successfully expanded '%s' to %s", name.c_str(),
          expanded_path.c_str());
  return false;  // Success
}

bool extension_matches_on_disk(const std::string &name,
                               const std::string &expected_version,
                               const std::string &expected_sha256,
                               std::string &error_message) {
  ResolvedVeb veb;
  if (resolve_veb(name, expected_version, veb, error_message) !=
      VebResolveStatus::kFound) {
    return true;
  }

  std::string actual_sha256;
  if (calculate_file_sha256(veb.path, actual_sha256)) {
    error_message = format_message(
        "Failed to compute SHA256 for extension '%s'", name.c_str());
    return true;
  }
  if (actual_sha256 != expected_sha256) {
    error_message = format_message(
        "Extension '%s' VEB file has changed: expected SHA256 '%s', current "
        "VEB has '%s'",
        name.c_str(), expected_sha256.c_str(), actual_sha256.c_str());
    return true;
  }
  return false;
}

std::string serialize_installed_extensions() {
  VictionaryClient &victionary = VictionaryClient::instance();
  auto guard = victionary.get_read_guard();

  std::vector<const ExtensionEntry *> all =
      guard.extensions().get_all_committed();
  if (all.empty()) return "";

  const std::string server_version = GetBuildVersion().to_string();
  const std::string schema_version = SchemaManager::get_version().to_string();

  rapidjson::StringBuffer sb;
  rapidjson::Writer<rapidjson::StringBuffer> w(sb);

  auto write_string = [&](const std::string &s) {
    w.String(s.c_str(), static_cast<rapidjson::SizeType>(s.size()));
  };

  w.StartObject();
  w.Key("format");
  w.Int(CLONE_EXTENSION_PAYLOAD_FORMAT);
  w.Key("server_version");
  write_string(server_version);
  w.Key("schema_version");
  write_string(schema_version);
  const char *build_id = VEF_BUILD_ID;
  const char *build_commit = VEF_BUILD_COMMIT;
  DBUG_EXECUTE_IF("villagesql_clone_donor_other_build", {
    build_id = "0000000000000000";
    build_commit = "other";
  });
  w.Key("build_id");
  w.String(build_id);
  w.Key("build_commit");
  w.String(build_commit);
  w.Key("extensions");
  w.StartArray();
  for (const ExtensionEntry *entry : all) {
    if (entry == nullptr) continue;
    // The protocol the extension registered, which the recipient checks
    // against its own load rules. A dev extension loaded here matched this
    // server's build ID, and the recipient must have the same file, so the
    // recipient needs the same build.
    const ExtensionDescriptor *desc =
        guard.extension_descriptors().get_committed(ExtensionDescriptorKey(
            entry->extension_name(), entry->extension_version));
    const vef_registration_t *reg =
        desc != nullptr ? desc->registration().registration : nullptr;
    w.StartObject();
    w.Key("name");
    write_string(entry->extension_name());
    w.Key("version");
    write_string(entry->extension_version);
    w.Key("veb_sha256");
    write_string(entry->veb_sha256);
    if (reg != nullptr) {
      w.Key("protocol");
      w.Uint(static_cast<unsigned>(reg->protocol));
    }
    w.EndObject();
  }
  w.EndArray();
  w.EndObject();

  return sb.GetString();
}

bool validate_cloned_extensions(const std::string &payload,
                                std::string *error_message) {
  auto fail = [&](const std::string &msg) {
    if (error_message != nullptr) *error_message = msg;
    return true;
  };

  // Empty payload: donor had no extensions (or is an older donor). Nothing to
  // validate.
  if (payload.empty()) return false;

  rapidjson::Document doc;
  doc.Parse(payload.c_str());
  if (doc.HasParseError() || !doc.IsObject() || !doc.HasMember("extensions") ||
      !doc["extensions"].IsArray()) {
    return fail("Malformed clone extension payload");
  }

  // Record the donor's identity for diagnostics. We do not reject on version
  // skew yet; the payload is self-describing so enforcement can be added later.
  const int format = doc.HasMember("format") && doc["format"].IsInt()
                         ? doc["format"].GetInt()
                         : 0;
  const char *server_version =
      doc.HasMember("server_version") && doc["server_version"].IsString()
          ? doc["server_version"].GetString()
          : "";
  const char *schema_version =
      doc.HasMember("schema_version") && doc["schema_version"].IsString()
          ? doc["schema_version"].GetString()
          : "";
  LogVSQL(INFORMATION_LEVEL,
          "Validating clone donor extensions: payload format %d, donor server "
          "version '%s', schema version '%s'",
          format, server_version, schema_version);

  // An older donor sends no build ID, and its extensions are not checked.
  const char *donor_build_id =
      doc.HasMember("build_id") && doc["build_id"].IsString()
          ? doc["build_id"].GetString()
          : nullptr;
  const char *donor_build_commit =
      doc.HasMember("build_commit") && doc["build_commit"].IsString()
          ? doc["build_commit"].GetString()
          : "";

  for (const auto &item : doc["extensions"].GetArray()) {
    // The protocol the extension registered on the donor. An older donor sends
    // none, and the extension is then not checked.
    const bool dev = item.IsObject() && item.HasMember("protocol") &&
                     item["protocol"].IsUint() &&
                     item["protocol"].GetUint() % 2 == 0;
    if (dev && donor_build_id != nullptr &&
        std::strcmp(donor_build_id, VEF_BUILD_ID) != 0 &&
        item.HasMember("name") && item["name"].IsString()) {
      return fail(std::string("Extension '") + item["name"].GetString() +
                  "' uses the unstable protocol and was built for the "
                  "donor's server build, not this one: donor build " +
                  donor_build_id + " (commit " + donor_build_commit +
                  "), this server build " VEF_BUILD_ID
                  " (commit " VEF_BUILD_COMMIT ")");
    }
    if (!item.IsObject() || !item.HasMember("name") ||
        !item.HasMember("version") || !item.HasMember("veb_sha256") ||
        !item["name"].IsString() || !item["version"].IsString() ||
        !item["veb_sha256"].IsString()) {
      return fail("Malformed clone extension payload");
    }
    std::string mismatch;
    if (extension_matches_on_disk(item["name"].GetString(),
                                  item["version"].GetString(),
                                  item["veb_sha256"].GetString(), mismatch)) {
      return fail(mismatch);
    }
  }
  return false;
}

// Validate, load, and register one installed extension. Resolves the VEB
// on disk, re-expands if necessary, dlopens the .so, parses the
// registration, registers types/VDFs/preview capabilities, and marks the
// in-memory descriptor for insertion.
//
// Returns false on success with `*registration` populated. Returns true on
// failure after logging an error; `*registration` may be partially
// populated on failure and should not be used by callers.
//
// Caller must hold a victionary write guard.
static bool load_one_extension(const VictionaryWriteGuard &guard, THD *thd,
                               const std::string &extension_name,
                               const std::string &expected_version,
                               const std::string &sha256,
                               ExtensionRegistration *registration) {
  // Find the VEB for the installed version and check its manifest.
  ResolvedVeb veb;
  std::string resolve_error;
  if (resolve_veb(extension_name, expected_version, veb, resolve_error) !=
      VebResolveStatus::kFound) {
    LogVSQL(ERROR_LEVEL, "Cannot load extension '%s' version '%s': %s",
            extension_name.c_str(), expected_version.c_str(),
            resolve_error.c_str());
    return true;
  }

  LogVSQL(INFORMATION_LEVEL, "Validated extension '%s' version '%s'",
          extension_name.c_str(), veb.version.c_str());

  std::string so_path = get_extension_so_path(extension_name, sha256);
  if (so_path.empty()) {
    LogVSQL(ERROR_LEVEL, "Failed to construct .so path for extension '%s'",
            extension_name.c_str());
    return true;
  }

  // Re-expand the VEB if the expansion cache has no usable .so.
  if (!expanded_so_is_usable(so_path)) {
    LogVSQL(INFORMATION_LEVEL,
            "Extension '%s' has no usable .so at '%s', re-expanding from VEB",
            extension_name.c_str(), so_path.c_str());
    std::string expanded_path;
    std::string reexpand_sha256;
    if (expand_veb_to_directory(extension_name, veb, expanded_path,
                                reexpand_sha256)) {
      LogVSQL(ERROR_LEVEL, "Failed to re-expand VEB for extension '%s'",
              extension_name.c_str());
      return true;
    }
    if (reexpand_sha256 != sha256) {
      LogVSQL(ERROR_LEVEL,
              "Extension '%s' VEB file has changed: database has SHA256 "
              "'%s', current VEB has '%s'",
              extension_name.c_str(), sha256.c_str(), reexpand_sha256.c_str());
      return true;
    }
  }

  std::string load_error;
  if (load_vef_extension({.extension_name = extension_name,
                          .reason = villagesql::services::LoadReason::kStartup,
                          .thd = thd},
                         so_path, vef_server_protocol_version, *registration,
                         load_error)) {
    LogVSQL(ERROR_LEVEL, "Failed to load VEF extension '%s': %s",
            extension_name.c_str(), load_error.c_str());
    return true;
  }

  // Unload the .so if its registration is rejected. The pending-update
  // rollback retries with the same `*registration`, so leaving it loaded would
  // leak the handle with capabilities populated. kShutdown mirrors how
  // load_vef_extension rolls back a failed startup load. The unload hook runs
  // only if the load hook did, which is not the case at startup.
  //
  // Registration below marks victionary descriptors that point into the .so,
  // and a failure part way leaves some of those marks uncommitted. Discard
  // them before unloading. Every extension loads in the same startup
  // transaction, so only the marks made after this savepoint are discarded.
  const VictionaryClient::Savepoint savepoint = guard.savepoint_all_tables(thd);
  auto unload_guard = create_scope_guard([thd, registration, &guard,
                                          &savepoint]() {
    guard.rollback_all_tables_to(thd, savepoint);
    unload_vef_extension(
        {.reason = villagesql::services::UnloadReason::kShutdown, .thd = thd},
        *registration);
    *registration = ExtensionRegistration{};
  });

  std::string reg_error;
  std::optional<ValidatedRegistration> validated = parse_extension_registration(
      *registration, extension_name, expected_version, reg_error);
  if (!validated) {
    LogVSQL(ERROR_LEVEL, "Failed to parse extension '%s': %s",
            extension_name.c_str(), reg_error.c_str());
    return true;
  }

  std::optional<ValidatedPreviewCapabilities> preview =
      parse_preview_capabilities(*registration, extension_name,
                                 expected_version, reg_error);
  if (!preview) {
    LogVSQL(ERROR_LEVEL, "Failed to parse extension '%s': %s",
            extension_name.c_str(), reg_error.c_str());
    return true;
  }

  if (register_preview_capabilities(guard, *thd, std::move(*preview),
                                    *validated, reg_error) ||
      register_validated_extension(guard, *thd, std::move(*validated),
                                   reg_error)) {
    LogVSQL(ERROR_LEVEL, "Failed to register extension '%s': %s",
            extension_name.c_str(), reg_error.c_str());
    return true;
  }

  // Build the descriptor's registration by copy: `*registration` keeps its own
  // copy so it is unloaded by the caller on success or unload_guard on failure.
  ExtensionRegistration desc_reg = *registration;
  if (guard.extension_descriptors().MarkForInsertion(
          *thd, ExtensionDescriptor(
                    ExtensionDescriptorKey(extension_name, expected_version),
                    std::move(desc_reg)))) {
    LogVSQL(ERROR_LEVEL, "Failed to register descriptor for extension '%s'",
            extension_name.c_str());
    return true;
  }

  unload_guard.release();
  LogVSQL(INFORMATION_LEVEL,
          "Successfully registered VEF extension '%s' from '%s'",
          extension_name.c_str(), so_path.c_str());
  return false;
}

bool load_installed_extensions(THD *thd) {
  LogVSQL(INFORMATION_LEVEL,
          "Loading installed extensions from villagesql.extensions table");

  if (!thd) {
    LogVSQL(ERROR_LEVEL, "No THD context for loading extensions");
    return true;
  }

  // Use VictionaryClient to access cached extension data
  VictionaryClient &victionary = VictionaryClient::instance();
  int row_count = -1;
  int success_count = 0;

  // For each installed extension, the sha256 of every expansion the cache
  // sweep keeps. The current build stays until a pending update is committed
  // by this restart, and the target build stays while the update is pending.
  std::map<std::string, std::set<std::string>> kept_expansions;

  // Collected during the main pass.
  //
  // pending_failures_to_persist: rows whose pending action we could not
  // apply this restart (precheck failed, extension has custom indexes we
  // don't yet support swapping, or target .so failed to load). The row
  // stays at its current version; pending_action is stamped MarkFailed
  // so it's queryable via INFORMATION_SCHEMA.EXTENSIONS.
  //
  // pending_applies_to_persist: rows whose pending action we successfully
  // applied. The extension row is rewritten to the target version + sha
  // with pending_action cleared, and every dependent custom_columns and
  // custom_sp_params row referencing the extension is rewritten to the
  // new version.
  //
  // Both kept by value so we don't depend on victionary pointers after
  // the write guard ends.
  struct PendingFailureToPersist {
    ExtensionKey key;
    PendingAction updated;
    std::string original_extension_version;
    std::string original_veb_sha256;
  };
  struct PendingApplyToPersist {
    ExtensionKey key;
    std::string target_version;
    std::string target_veb_sha256;
    std::string current_version;  // for filtering dependent rows below
  };
  std::vector<PendingFailureToPersist> pending_failures_to_persist;
  std::vector<PendingApplyToPersist> pending_applies_to_persist;

  {
    auto guard = victionary.get_write_guard();

    // Get all committed extensions from cache
    std::vector<const ExtensionEntry *> all_extensions =
        guard.extensions().get_all_committed();

    row_count = all_extensions.size();

    // Log a warning once if --villagesql-skip-extension-updates is set
    // AND there are pending actions to bypass. The operator queries
    // I_S.EXTENSIONS to see them and clears each via a same-version
    // ALTER EXTENSION ... AT RESTART on the next startup (without the
    // flag). Nothing is mutated by the flag itself.
    if (opt_villagesql_skip_extension_updates) {
      int pending_count = 0;
      for (const ExtensionEntry *e : all_extensions) {
        if (e && e->has_pending_action()) ++pending_count;
      }
      if (pending_count > 0) {
        LogVSQL(
            WARNING_LEVEL,
            "--villagesql-skip-extension-updates is set: bypassing %d "
            "pending extension update(s). Extensions load at their "
            "currently-installed version. Query "
            "INFORMATION_SCHEMA.EXTENSIONS to see the pending actions; clear "
            "each via ALTER EXTENSION <name> "
            "VERSION '<current>' AT RESTART, then restart without the flag.",
            pending_count);
      }
    }

    // Validate and register each extension
    for (const ExtensionEntry *entry : all_extensions) {
      if (!entry) continue;

      const std::string &extension_name = entry->extension_name();
      const std::string &expected_version = entry->extension_version;
      const std::string &sha256 = entry->veb_sha256;

      // A pending action means we have an upgrade to perform. Decide
      // whether we can apply it this restart. If yes, load the target
      // .so and stage row rewrites; if no, stamp MarkFailed with the
      // reason and load the current .so instead. version_to_load /
      // sha_to_load below control which .so we hand to load_one_extension.
      // staged_apply records whether an apply record was pushed for this
      // extension, so the load-failure branch can roll it back without
      // peeking at pending_applies_to_persist.back().
      std::string version_to_load = expected_version;
      std::string sha_to_load = sha256;
      bool staged_apply = false;

      // --villagesql-skip-extension-updates bypasses pending-action
      // processing (warning logged once above). The row is left
      // untouched on disk.
      if (entry->has_pending_action() &&
          !opt_villagesql_skip_extension_updates) {
        const std::string target_version =
            entry->pending_action->target_version();
        const std::string target_sha =
            entry->pending_action->target_veb_sha256();

        std::string failure_reason;

        // At the restart-apply site we surface pending-update failures via
        // pending_last_error, not the SQL diagnostics area. The precheck
        // callees below (ResolveTargetSoPath, RunUpdatePreCheck, ...) all
        // return structured error_message out-params, but internally they
        // may transitively call villagesql_error (e.g.
        // expand_veb_to_directory) which stashes a condition onto THD's
        // diagnostics area via current_thd. Push a scratch diagnostics
        // area for the duration of the precheck block so any such
        // condition lands in the scratch and is discarded when we pop; the
        // parent DA is never touched. This is MySQL's designed-for-purpose
        // mechanism for exactly this pattern.
        //
        // TODO(villagesql-general): consolidate internal helpers on structured
        // error-string out-params and translate to villagesql_error only at
        // the SQL boundary (ALTER call site). That would remove the need
        // for this scratch DA entirely and align the internal call surface
        // with the subprocess-precheck story. Remove the NOTE in
        // sql_extension_update_precheck.cc mentioning this TODO.
        //
        // TODO(villagesql): load_installed_extensions has grown large;
        // break the per-extension work into a purpose-driven helper.
        //
        // Manual push/pop: scope is short and linear; no guard needed.
        Diagnostics_area scratch_da(false);
        thd->push_diagnostics_area(&scratch_da);

        // Precheck: build the same snapshot the live ALTER path uses.
        std::string resolved_target_sha;
        std::string target_so_path;
        if (villagesql::veb::ResolveTargetSoPath(
                extension_name, target_version, &resolved_target_sha,
                &target_so_path, &failure_reason)) {
          // failure_reason already populated by the helper.
        } else if (resolved_target_sha != target_sha) {
          char msg[512];
          snprintf(msg, sizeof(msg),
                   "Target VEB sha256 changed since ALTER: expected %s, "
                   "got %s",
                   target_sha.c_str(), resolved_target_sha.c_str());
          failure_reason = msg;
        } else {
          // The enclosing scope already holds a victionary write guard,
          // which the helper accepts as well as a read guard.
          villagesql::veb::UpdatePreCheckInput input;
          villagesql::veb::BuildUpdatePreCheckSnapshot(
              guard, extension_name, expected_version, target_version,
              std::move(target_so_path), &input);
          const villagesql::veb::UpdatePreCheckResult result =
              villagesql::veb::RunUpdatePreCheck(input);
          if (!result.ok) failure_reason = result.error_message;
        }

        thd->pop_diagnostics_area();

        if (failure_reason.empty()) {
          // Apply the pending update. Load the target .so instead of the
          // current one; stage row rewrites for the extensions row and the
          // rows that depend on it.
          LogVSQL(INFORMATION_LEVEL,
                  "Extension '%s': applying pending update from '%s' to '%s' "
                  "(requested at %s)",
                  extension_name.c_str(), expected_version.c_str(),
                  target_version.c_str(),
                  entry->pending_action->requested_at().c_str());
          pending_applies_to_persist.push_back(
              {entry->key(), target_version, target_sha, expected_version});
          staged_apply = true;
          version_to_load = target_version;
          sha_to_load = target_sha;
        } else {
          LogVSQL(WARNING_LEVEL,
                  "Extension '%s' pending update to version '%s' not applied: "
                  "%s. Loading current version '%s'.",
                  extension_name.c_str(), target_version.c_str(),
                  failure_reason.c_str(), expected_version.c_str());
          PendingAction updated = *entry->pending_action;
          updated.MarkFailed(std::move(failure_reason));
          pending_failures_to_persist.push_back(
              {entry->key(), std::move(updated), expected_version, sha256});
        }
      }

      ExtensionRegistration registration;
      if (load_one_extension(guard, thd, extension_name, version_to_load,
                             sha_to_load, &registration)) {
        // If we were trying to apply a pending update and the target .so
        // failed to load, roll back to the current version: pop the apply
        // record, add a failure record with the load-failure reason, and
        // retry with the current .so. The server always comes up.
        // staged_apply implies the apply record was pushed in this
        // iteration and no other push_back has happened since, so it is
        // safe to pop_back() -- but we also assert via extension_name
        // match to catch code changes that break the invariant.
        if (staged_apply) {
          assert(!pending_applies_to_persist.empty() &&
                 pending_applies_to_persist.back().key.extension_name() ==
                     extension_name);
          pending_applies_to_persist.pop_back();
          staged_apply = false;
          LogVSQL(WARNING_LEVEL,
                  "Extension '%s' pending update to version '%s' not applied: "
                  "target .so failed to load. Falling back to current version "
                  "'%s'.",
                  extension_name.c_str(), version_to_load.c_str(),
                  expected_version.c_str());
          PendingAction updated = *entry->pending_action;
          updated.MarkFailed("Target .so failed to load at restart");
          pending_failures_to_persist.push_back(
              {entry->key(), std::move(updated), expected_version, sha256});
          if (load_one_extension(guard, thd, extension_name, expected_version,
                                 sha256, &registration)) {
            return true;
          }
        } else {
          return true;
        }
      }
      success_count++;

      // An applied update is committed below before the sweep runs, so only
      // its target build stays. Otherwise the current build stays, and so
      // does the target of an update that is still pending.
      std::set<std::string> &keep = kept_expansions[extension_name];
      if (staged_apply) {
        keep.insert(sha_to_load);
      } else {
        keep.insert(sha256);
        if (entry->has_pending_action())
          keep.insert(entry->pending_action->target_veb_sha256());
      }
    }
  }

  LogVSQL(INFORMATION_LEVEL, "Validated %d of %d installed extensions",
          success_count, row_count);

  // Persist any pending-update decisions we made during the loop: either
  // stamp a failure onto the row (row stays at current version) or apply
  // the update (rewrite extensions + custom_columns + custom_sp_params to
  // the new version). Done outside the victionary write guard so
  // open_and_lock_tables can acquire its own MDLs cleanly.
  //
  // Reachability: everything in this persist block only executes when at
  // least one extension had a pending action at startup. A vanilla startup
  // with no pending actions skips the block entirely (both decision
  // vectors are empty) and the atomicity logic below is unreachable.
  //
  // Transaction lifecycle: the enclosing frame in
  // do_init_extension_infrastructure (villagesql/sql/initialize.cc) wraps
  // this whole function in an autocommit-off transaction and issues
  // trans_commit_stmt + trans_commit if we return false, or trans_rollback
  // if we return true. So write_all_uncommitted_entries below just needs
  // to flush the victionary's uncommitted operations into the row buffer;
  // the caller commits the storage engine transaction.
  //
  // Failure policy: any MarkForUpdate or write_all_uncommitted_entries
  // failure below returns true (server startup fails). Realistic causes
  // are (a) OOM, which the underlying my_error already marks
  // ME_FATALERROR, or (b) a bug in this code or the victionary layer
  // (e.g. divergence between the in-memory cache and the on-disk system
  // tables). Both are conditions where refusing to come up is safer than
  // committing partial pending-action state.
  //
  // Operator recovery: --villagesql-skip-extension-updates bypasses the
  // pending-action processing entirely for the restart, so a corrupt
  // pending_action row that would otherwise trigger a startup failure
  // here can be worked around. See the warning-log-and-gate above.
  if (!pending_failures_to_persist.empty() ||
      !pending_applies_to_persist.empty()) {
    // Open all five tables the persist step may need. custom_columns,
    // custom_sp_params, custom_indexes and custom_index_columns are only
    // touched when we're applying an update, but it's simpler to open them
    // unconditionally than to branch on the decision vector shapes.
    Table_ref ext_table(SchemaManager::VILLAGESQL_SCHEMA_NAME,
                        SchemaManager::EXTENSIONS_TABLE_NAME, TL_WRITE,
                        MDL_SHARED_WRITE);
    Table_ref columns_table(SchemaManager::VILLAGESQL_SCHEMA_NAME,
                            SchemaManager::COLUMNS_TABLE_NAME, TL_WRITE,
                            MDL_SHARED_WRITE);
    Table_ref sp_params_table(SchemaManager::VILLAGESQL_SCHEMA_NAME,
                              SchemaManager::SP_PARAMS_TABLE_NAME, TL_WRITE,
                              MDL_SHARED_WRITE);
    Table_ref indexes_table(SchemaManager::VILLAGESQL_SCHEMA_NAME,
                            SchemaManager::INDEXES_TABLE_NAME, TL_WRITE,
                            MDL_SHARED_WRITE);
    Table_ref index_columns_table(SchemaManager::VILLAGESQL_SCHEMA_NAME,
                                  SchemaManager::INDEX_COLUMNS_TABLE_NAME,
                                  TL_WRITE, MDL_SHARED_WRITE);
    ext_table.next_global = ext_table.next_local = &columns_table;
    columns_table.next_global = columns_table.next_local = &sp_params_table;
    sp_params_table.next_global = sp_params_table.next_local = &indexes_table;
    indexes_table.next_global = indexes_table.next_local = &index_columns_table;
    index_columns_table.next_global = index_columns_table.next_local = nullptr;
    if (open_and_lock_tables(thd, &ext_table, MYSQL_LOCK_IGNORE_TIMEOUT)) {
      LogVSQL(ERROR_LEVEL,
              "Failed to open %s.%s / %s / %s / %s / %s to persist "
              "pending-update decisions; state will not be persisted this "
              "restart",
              SchemaManager::VILLAGESQL_SCHEMA_NAME,
              SchemaManager::EXTENSIONS_TABLE_NAME,
              SchemaManager::COLUMNS_TABLE_NAME,
              SchemaManager::SP_PARAMS_TABLE_NAME,
              SchemaManager::INDEXES_TABLE_NAME,
              SchemaManager::INDEX_COLUMNS_TABLE_NAME);
      return true;
    } else {
      // Close the open tables on any exit from the persist block. The
      // enclosing bootstrap context doesn't run statement-end cleanup, so
      // leaked open tables trip an assertion in THD::cleanup at shutdown.
      auto close_guard =
          create_scope_guard([thd] { close_thread_tables(thd); });

      bool any_marked = false;
      {
        // Hold the victionary write guard only for the in-memory mark step,
        // not across the table writes below.
        auto guard = victionary.get_write_guard();

        // Failures: rewrite the extensions row with a MarkFailed pending
        // action. Version + sha stay at the current values.
        for (auto &pending : pending_failures_to_persist) {
          ExtensionEntry updated(pending.key,
                                 std::move(pending.original_extension_version),
                                 std::move(pending.original_veb_sha256));
          updated.pending_action = std::move(pending.updated);
          if (guard.extensions().MarkForUpdate(*thd, std::move(updated),
                                               pending.key)) {
            LogVSQL(ERROR_LEVEL,
                    "Failed to mark pending-update failure for extension '%s'",
                    pending.key.extension_name().c_str());
            return true;
          }
          any_marked = true;
        }

        // Applies: rewrite the extensions row to the target version + sha
        // with pending_action cleared, then rewrite every dependent
        // custom_columns, custom_sp_params, custom_indexes and
        // custom_index_columns row that references the current version.
        for (auto &pending : pending_applies_to_persist) {
          ExtensionEntry updated(pending.key, pending.target_version,
                                 pending.target_veb_sha256);
          // pending_action left std::nullopt: the swap is done.
          if (guard.extensions().MarkForUpdate(*thd, std::move(updated),
                                               pending.key)) {
            LogVSQL(ERROR_LEVEL, "Failed to stage extension-row apply for '%s'",
                    pending.key.extension_name().c_str());
            return true;
          }
          any_marked = true;

          const std::string &ext_name = pending.key.extension_name();
          const std::string &from_version = pending.current_version;
          const std::string &to_version = pending.target_version;

          // TODO(villagesql-general): the set of extension-owned systables
          // (columns, sp_params, custom_indexes, ...) is enumerated by
          // name at every caller that operates on an extension's rows:
          // UNINSTALL EXTENSION (delete sweep + use-count check),
          // update-precheck (snapshot build), and this apply site
          // (rewrite extension_version). Adding a new extension-owned
          // table today requires editing every caller. Centralize the
          // enumeration on VictionaryClient -- e.g. an
          // UninstallExtensionRows(match) closed operation, a
          // RewriteExtensionVersion(match, to_version) closed operation,
          // and a visit_extension_dependent_maps(visitor) for the
          // non-uniform callers (precheck snapshot, use-count check).
          // Design once, migrate all sites, one follow-up PR.

          // Snapshot the committed dependent rows before mutating, then
          // rewrite each one to the new extension_version.
          std::vector<const ColumnEntry *> dep_cols =
              guard.columns().get_all_committed();
          for (const auto *col : dep_cols) {
            if (col == nullptr || col->extension_name != ext_name ||
                col->extension_version != from_version)
              continue;
            ColumnEntry new_col(col->key(), col->extension_name, to_version,
                                col->type_name, col->type_parameters);
            if (guard.columns().MarkForUpdate(*thd, std::move(new_col),
                                              col->key())) {
              LogVSQL(ERROR_LEVEL,
                      "Failed to stage custom_columns rewrite for '%s' "
                      "column '%s.%s.%s'",
                      ext_name.c_str(), col->db_name().c_str(),
                      col->table_name().c_str(), col->column_name().c_str());
              return true;
            }
          }

          std::vector<const SpParamEntry *> dep_sps =
              guard.sp_params().get_all_committed();
          for (const auto *sp : dep_sps) {
            if (sp == nullptr || sp->extension_name != ext_name ||
                sp->extension_version != from_version)
              continue;
            SpParamEntry new_sp(sp->key(), sp->extension_name, to_version,
                                sp->type_name, sp->type_parameters);
            if (guard.sp_params().MarkForUpdate(*thd, std::move(new_sp),
                                                sp->key())) {
              LogVSQL(ERROR_LEVEL,
                      "Failed to stage custom_sp_params rewrite for '%s' "
                      "param '%s.%s.%s'",
                      ext_name.c_str(), sp->db_name().c_str(),
                      sp->sp_name().c_str(), sp->param_name().c_str());
              return true;
            }
          }

          std::vector<const IndexEntry *> dep_indexes =
              guard.custom_indexes().get_all_committed();
          for (const auto *idx : dep_indexes) {
            if (idx == nullptr || idx->extension_name != ext_name ||
                idx->extension_version != from_version)
              continue;
            IndexEntry new_idx(idx->key(), idx->index_id, idx->extension_name,
                               to_version, idx->index_type_name,
                               idx->index_type_parameters);
            if (guard.custom_indexes().MarkForUpdate(*thd, std::move(new_idx),
                                                     idx->key())) {
              LogVSQL(ERROR_LEVEL,
                      "Failed to stage custom_indexes rewrite for '%s' "
                      "index '%s.%s.%s'",
                      ext_name.c_str(), idx->db_name().c_str(),
                      idx->table_name().c_str(), idx->index_name().c_str());
              return true;
            }
          }

          // A key part names its profile by extension and version, so the
          // profile resolves only against the version installed after the
          // restart.
          std::vector<const IndexColumnEntry *> dep_key_parts =
              guard.custom_index_columns().get_all_committed();
          for (const auto *kp : dep_key_parts) {
            if (kp == nullptr || kp->profile_extension_name != ext_name ||
                kp->profile_extension_version != from_version)
              continue;
            IndexColumnEntry new_kp(kp->key(), kp->column_name,
                                    kp->profile_extension_name, to_version,
                                    kp->profile_name);
            if (guard.custom_index_columns().MarkForUpdate(
                    *thd, std::move(new_kp), kp->key())) {
              LogVSQL(ERROR_LEVEL,
                      "Failed to stage custom_index_columns rewrite for '%s' "
                      "index id %llu key part %u",
                      ext_name.c_str(),
                      static_cast<unsigned long long>(kp->index_id()),
                      kp->key_position());
              return true;
            }
          }
        }
      }
      // DBUG hook: with --debug=+d,villagesql_fail_pending_persist the
      // write is treated as if the SE-layer call failed. Used by mtr
      // tests to exercise the fail-startup and recovery-via-skip-flag
      // paths without needing a real SE-layer failure.
      if (any_marked &&
          (victionary.write_all_uncommitted_entries(thd) ||
           DBUG_EVALUATE_IF("villagesql_fail_pending_persist", true, false))) {
        LogVSQL(ERROR_LEVEL,
                "Failed to persist pending-update decision(s) to %s.%s / %s / "
                "%s / %s / %s",
                SchemaManager::VILLAGESQL_SCHEMA_NAME,
                SchemaManager::EXTENSIONS_TABLE_NAME,
                SchemaManager::COLUMNS_TABLE_NAME,
                SchemaManager::SP_PARAMS_TABLE_NAME,
                SchemaManager::INDEXES_TABLE_NAME,
                SchemaManager::INDEX_COLUMNS_TABLE_NAME);
        return true;
      }
    }
  }

  // Remove expansion-cache directories that no installed extension needs.
  // The cache is a fast path only. Nothing consults it as authoritative
  // state, so skipping cleanup on failure paths (which all return true and
  // abort startup) is safe. The sweep is idempotent and authoritative. It
  // walks every directory in the cache and removes any not named in
  // kept_expansions. Nothing is missed by skipped runs. Whenever the operator
  // does get a successful startup, the cache is fully reconciled in one pass.
  cleanup_orphaned_expansion_directories(kept_expansions);

  return false;
}

// True when an entry name has the form of a committed {sha256} expansion: 64
// lowercase hex digits, as calculate_file_sha256 produces.
static bool is_sha256_dir_name(const std::string &entry_name) {
  return entry_name.size() == 64 && std::ranges::all_of(entry_name, [](char c) {
           return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
         });
}

// Remove every staging directory inside {cache}/{name}/, and every {sha256}/
// directory whose sha256 is not in `keep`. Returns how many were removed.
static int remove_stale_expansion_dirs(const std::string &name_dir_path,
                                       const std::set<std::string> &keep) {
  std::error_code ec;
  std::filesystem::directory_iterator it(name_dir_path, ec);
  if (ec) {
    LogVSQL(WARNING_LEVEL, "Failed to open expansion directory: %s",
            name_dir_path.c_str());
    return 0;
  }

  int removed_count = 0;
  for (const std::filesystem::directory_iterator end; it != end;
       it.increment(ec)) {
    std::string entry_name = it->path().filename().string();
    const bool is_staging = is_staging_dir_name(entry_name);
    if (!is_staging &&
        (!is_sha256_dir_name(entry_name) || keep.contains(entry_name)))
      continue;

    char stale_path_buf[FN_REFLEN];
    fn_format(stale_path_buf, entry_name.c_str(), name_dir_path.c_str(), "", 0);

    LogVSQL(INFORMATION_LEVEL, "Removing stale expansion %s directory: %s",
            is_staging ? "staging" : "build", stale_path_buf);
    std::error_code remove_ec;
    std::filesystem::remove_all(stale_path_buf, remove_ec);
    if (!remove_ec) {
      removed_count++;
    } else {
      LogVSQL(WARNING_LEVEL,
              "Failed to remove stale expansion directory: %s (error: %s)",
              stale_path_buf, remove_ec.message().c_str());
    }
  }

  return removed_count;
}

void cleanup_orphaned_expansion_directories(
    const std::map<std::string, std::set<std::string>> &kept_expansions) {
  LogVSQL(INFORMATION_LEVEL, "Cleaning up orphaned expansion directories");

  std::string expanded_base_path = get_expansion_cache_base_path();

  // Check if .veb_expansion_cache directory exists
  MY_STAT expanded_stat;
  if (!my_stat(expanded_base_path.c_str(), &expanded_stat, MYF(0)) ||
      !MY_S_ISDIR(expanded_stat.st_mode)) {
    LogVSQL(INFORMATION_LEVEL, "No .veb_expansion_cache directory found");
    return;
  }

  // Open .veb_expansion_cache directory
  std::error_code ec;
  std::filesystem::directory_iterator it(expanded_base_path, ec);
  if (ec) {
    LogVSQL(WARNING_LEVEL, "Failed to open .veb_expansion_cache directory");
    return;
  }

  // Scan for extension name directories
  int removed_count = 0;

  for (const std::filesystem::directory_iterator end; it != end;
       it.increment(ec)) {
    std::string extension_name = it->path().filename().string();

    char name_dir_path_buf[FN_REFLEN];
    fn_format(name_dir_path_buf, extension_name.c_str(),
              expanded_base_path.c_str(), "", 0);
    std::string name_dir_path(name_dir_path_buf);

    // Check if this is a directory
    MY_STAT name_stat;
    if (!my_stat(name_dir_path.c_str(), &name_stat, MYF(0)) ||
        !MY_S_ISDIR(name_stat.st_mode)) {
      continue;
    }

    // If extension is not installed, remove entire {name}/ directory
    auto kept = kept_expansions.find(extension_name);
    if (kept == kept_expansions.end()) {
      LogVSQL(INFORMATION_LEVEL, "Removing orphaned expansion directory: %s",
              name_dir_path.c_str());

      std::error_code remove_ec;
      std::filesystem::remove_all(name_dir_path, remove_ec);
      if (!remove_ec) {
        removed_count++;
      } else {
        LogVSQL(WARNING_LEVEL,
                "Failed to remove orphaned directory: %s (error: %s)",
                name_dir_path.c_str(), remove_ec.message().c_str());
      }
      continue;
    }

    // The extension is installed, so its {name}/ directory stays. Sweep the
    // staging directories and the builds it no longer needs.
    removed_count += remove_stale_expansion_dirs(name_dir_path, kept->second);
  }

  if (removed_count > 0) {
    LogVSQL(INFORMATION_LEVEL, "Cleaned up %d orphaned expansion directories",
            removed_count);
  } else {
    LogVSQL(INFORMATION_LEVEL, "No orphaned expansion directories found");
  }
}

static std::string format_dlerror() {
  const char *errmsg;
  int error_number = dlopen_errno;
  DLERROR_GENERATE(errmsg, error_number);
  char buf[256];
  snprintf(buf, sizeof(buf), "error %d (%s)", error_number,
           errmsg && errmsg[0] ? errmsg : "unknown");
  return buf;
}

template <typename T>
static T lookup_symbol(void *handle, const char *symbol_name,
                       std::string &error_message) {
  void *sym = dlsym(handle, symbol_name);
  if (sym == nullptr) {
    error_message =
        std::string(symbol_name) + " not found: " + format_dlerror();
    return nullptr;
  }
  return reinterpret_cast<T>(sym);
}

// Whether a function called at `protocol` may use type id `id`. An id the
// server does not know is never valid; BINARY needs VEF_PROTOCOL_5.
static bool is_known_type_id(vef_type_id id, vef_protocol_t protocol) {
  switch (id) {
    case VEF_TYPE_STRING:
    case VEF_TYPE_REAL:
    case VEF_TYPE_INT:
    case VEF_TYPE_CUSTOM:
      return true;
    case VEF_TYPE_BINARY:
      return protocol >= VEF_PROTOCOL_5;
  }
  return false;
}

// Contents of one function descriptor. Reads only protocol-1 fields, so it is
// safe for a descriptor declaring any protocol version. `index` names the slot
// for descriptors that have no usable name of their own. `protocol` is the
// registration's: a call is marshalled at the protocol negotiated from it, not
// at the descriptor's own, which may be higher.
static bool check_func_desc(const vef_func_desc_t *f, unsigned int index,
                            vef_protocol_t protocol,
                            std::string &error_message) {
  if (f->name == nullptr) {
    error_message =
        "invalid func descriptor: no name at index " + std::to_string(index);
    return true;
  }
  if (f->vdf == nullptr) {
    error_message =
        std::string("VDF '") + f->name + "' has no vdf function pointer";
    return true;
  }
  if (f->signature == nullptr) {
    error_message = std::string("VDF '") + f->name + "' has no signature";
    return true;
  }

  const vef_signature_t *sig = f->signature;
  // params is nullptr for a varargs signature by definition; the count is a
  // sentinel there, not a length, so nothing below it may be indexed.
  if (sig->param_count != VEF_PARAM_VARARGS) {
    if (sig->param_count > 0 && sig->params == nullptr) {
      error_message = std::string("VDF '") + f->name + "' declares " +
                      std::to_string(sig->param_count) +
                      " params but the params array is a nullptr";
      return true;
    }
    for (unsigned int i = 0; i < sig->param_count; i++) {
      if (!is_known_type_id(sig->params[i].id, protocol)) {
        error_message = std::string("VDF '") + f->name + "' param " +
                        std::to_string(i + 1) + " has type id " +
                        std::to_string(sig->params[i].id) +
                        ", which its protocol does not define";
        return true;
      }
      if (sig->params[i].id == VEF_TYPE_CUSTOM &&
          sig->params[i].custom_type == nullptr) {
        error_message = std::string("VDF '") + f->name + "' param " +
                        std::to_string(i + 1) +
                        " is a CUSTOM type but names no type";
        return true;
      }
    }
  }
  if (!is_known_type_id(sig->return_type.id, protocol)) {
    error_message = std::string("VDF '") + f->name + "' returns type id " +
                    std::to_string(sig->return_type.id) +
                    ", which its protocol does not define";
    return true;
  }
  if (sig->return_type.id == VEF_TYPE_CUSTOM &&
      sig->return_type.custom_type == nullptr) {
    error_message = std::string("VDF '") + f->name +
                    "' returns a CUSTOM type but names no type";
    return true;
  }
  return false;
}

// Contents of one type descriptor, the counterpart to check_func_desc. Covers
// only what every protocol requires of a v1 field, which is what lets this run
// without knowing the negotiated protocol: a name to be addressed by, and a
// decode buffer size.
//
// Deliberately unexamined: persisted_length and the presence of
// encode/decode/compare. They became protocol-dependent, so they stay with the
// per-protocol builders that can read those fields.
static bool check_type_desc(const vef_type_desc_t *t, unsigned int index,
                            std::string &error_message) {
  if (t->name == nullptr) {
    error_message =
        "invalid type descriptor: no name at index " + std::to_string(index);
    return true;
  }
  if (t->max_decode_buffer_length <= 0) {
    error_message = std::string("type '") + t->name +
                    "' declares max_decode_buffer_length " +
                    std::to_string(t->max_decode_buffer_length) +
                    " (must be > 0)";
    return true;
  }
  return false;
}

bool check_vef_registration(const vef_registration_t *registration,
                            std::string &error_message) {
  if (registration == nullptr) {
    error_message = "invalid registration: nullptr";
    return true;
  }
  // The SDK rejects a half-registered pair at compile time; an extension that
  // arrives with one anyway was not built by it.
  if (registration->protocol >= VEF_PROTOCOL_5 &&
      (registration->on_init == nullptr) !=
          (registration->on_deinit == nullptr)) {
    error_message =
        registration->on_init == nullptr
            ? "extension registers an on_deinit hook without an on_init"
            : "extension registers an on_init hook without an on_deinit";
    return true;
  }
  // Check registration function members.
  if (registration->func_count > 0 && registration->funcs == nullptr) {
    error_message =
        "invalid registration: " + std::to_string(registration->func_count) +
        " funcs but the funcs array is a nullptr";
    return true;
  }
  for (unsigned int i = 0; i < registration->func_count; i++) {
    if (registration->funcs[i] == nullptr) {
      error_message =
          "invalid registration: func descriptor nullptr at index " +
          std::to_string(i);
      return true;
    }
    // The SDK stamps every function descriptor with the registration's own
    // protocol, so a lower one means the .so did not come from a supported
    // path: extensions are built against the C++ API, not this ABI header.
    // Consumers gate the post-v1 fields on the descriptor's protocol, so an
    // inconsistent pair would have them reading past what the extension
    // allocated. Establishing it here lets those consumers gate on the
    // negotiated protocol alone.
    //
    // Type descriptors are deliberately exempt: the type builder computes
    // their protocol per feature, so a type declaring less than its
    // registration is the normal case.
    if (should_assert_if_false(registration->funcs[i]->protocol >=
                               registration->protocol)) {
      error_message =
          "invalid registration: func descriptor at index " +
          std::to_string(i) + " declares protocol " +
          std::to_string(
              static_cast<unsigned>(registration->funcs[i]->protocol)) +
          ", below the registration's " +
          std::to_string(static_cast<unsigned>(registration->protocol));
      return true;
    }
    if (check_func_desc(registration->funcs[i], i, registration->protocol,
                        error_message))
      return true;
  }
  // Check registration type members.
  if (registration->type_count > 0 && registration->types == nullptr) {
    error_message =
        "invalid registration: " + std::to_string(registration->type_count) +
        " types but the types array is a nullptr";
    return true;
  }
  for (unsigned int i = 0; i < registration->type_count; i++) {
    if (registration->types[i] == nullptr) {
      error_message =
          "invalid registration: type descriptor nullptr at index " +
          std::to_string(i);
      return true;
    }
    if (check_type_desc(registration->types[i], i, error_message)) return true;
  }
  return false;
}

#ifndef NDEBUG
namespace {
// A ping slot tagged as no sub-struct, for the villagesql_slot_ping_bad_tag
// debug hook in open_vef_extension().
const vef_ping_service_t kMistaggedPing{{VEF_SLOT_TAG_NONE}, nullptr};
}  // namespace
#endif

// Reads a NUL-terminated string an extension exports as `symbol_name`, or
// returns an empty view if it exports none. Reads at most 64 bytes, so a
// symbol of some other kind cannot run the read off the end.
static std::string_view lookup_string_symbol(void *handle,
                                             const char *symbol_name) {
  const auto *value = static_cast<const char *>(dlsym(handle, symbol_name));
  if (value == nullptr) return {};
  return {value, strnlen(value, 64)};
}

// The part of a build ID error that names both builds.
static std::string describe_builds(std::string_view ext_id,
                                   std::string_view ext_commit) {
  return "extension build " + std::string(ext_id) + " (commit " +
         std::string(ext_commit.empty() ? "unknown" : ext_commit) +
         "), server build " VEF_BUILD_ID " (commit " VEF_BUILD_COMMIT ")";
}

bool open_vef_extension(const std::string &so_path, vef_protocol_t max_protocol,
                        ExtensionRegistration &registration,
                        std::string &error_message) {
  LogVSQL(INFORMATION_LEVEL, "Loading VEF extension from: %s", so_path.c_str());

  registration.so_path.clear();
  registration.dlhandle = nullptr;
  registration.registration = nullptr;
  registration.unregister_func = nullptr;

  // Callers ought to have checked this. Log or assert if not.
  if (should_assert_if_false(expanded_so_is_usable(so_path))) {
    error_message = "so file is missing or empty: " + so_path;
    return true;
  }

  // RTLD_LOCAL ensures each extension's symbols are isolated. Without it,
  // macOS defaults to RTLD_GLOBAL, allowing the dynamic linker to coalesce
  // weak symbols (e.g. C++ template instantiations) across extensions, causing
  // one extension to call another's function implementations.
  void *handle = dlopen(so_path.c_str(), RTLD_NOW | RTLD_LOCAL);
  if (handle == nullptr) {
    error_message = "failed to load so: " + format_dlerror();
    return true;
  }
  // Released, along with unregister_guard, once the registration is accepted.
  auto dlclose_guard = create_scope_guard([handle]() { dlclose(handle); });

  auto vef_register = lookup_symbol<vef_register_func_t>(
      handle, VEF_REGISTER_FUNC_NAME, error_message);
  if (vef_register == nullptr) {
    return true;
  }

  auto vef_unregister = lookup_symbol<vef_unregister_func_t>(
      handle, VEF_UNREGISTER_FUNC_NAME, error_message);
  if (vef_unregister == nullptr) {
    return true;
  }

  // The service slots are filled whatever protocol is offered. An extension
  // reads them only when it registers at their protocol or later.
  vef_register_arg_t register_arg = {
      .protocol = max_protocol,
      .mysql_version = {MYSQL_VERSION_MAJOR, MYSQL_VERSION_MINOR,
                        MYSQL_VERSION_PATCH, nullptr},
      .vef_version = {VSQL_MAJOR_VERSION, VSQL_MINOR_VERSION,
                      VSQL_PATCH_VERSION, nullptr},
      .ping = villagesql::services::ping_service()};

  // Tests of the SDK's slot checks: a server that does not fill a slot, and a
  // slot that points at the wrong sub-struct.
  DBUG_EXECUTE_IF("villagesql_slot_ping_null",
                  { register_arg.ping = nullptr; });
  DBUG_EXECUTE_IF("villagesql_slot_ping_bad_tag",
                  { register_arg.ping = &kMistaggedPing; });

  vef_registration_t *reg = vef_register(&register_arg);
  if (reg == nullptr) {
    error_message = "vef_register returned nullptr";
    return true;
  }

  const vef_protocol_t negotiated_protocol =
      std::min(max_protocol, reg->protocol);

  // Declared after dlclose_guard, so it runs first: the extension's code must
  // still be mapped when vef_unregister is called.
  auto unregister_guard =
      create_scope_guard([vef_unregister, reg, negotiated_protocol]() {
        vef_unregister_arg_t unregister_arg = {negotiated_protocol};
        vef_unregister(&unregister_arg, reg);
      });

  // Reject extensions compiled against an old unstable protocol version.
  // Even-numbered protocol versions are unstable; only the current one
  // (max_protocol) is accepted. Odd versions are stable and always accepted.
  if (reg->protocol % 2 == 0 && reg->protocol != max_protocol) {
    error_message = "extension uses obsolete unstable protocol version " +
                    std::to_string(reg->protocol) +
                    " (current: " + std::to_string(max_protocol) + ")";
    return true;
  }

  // A dev extension must come from this server build's SDK, because another
  // build may lay out the dev structs differently. Only protocol has been read
  // so far, and it is in the stable prefix. One without a build ID predates the
  // check, or comes from an SDK that does not export it.
  if (reg->protocol % 2 == 0) {
    const std::string_view ext_build_id =
        lookup_string_symbol(handle, VEF_BUILD_ID_SYMBOL);
    if (ext_build_id.empty()) {
      error_message = "extension uses unstable protocol version " +
                      std::to_string(reg->protocol) +
                      " but exports no build ID, so it cannot be matched to "
                      "this server build (build " VEF_BUILD_ID
                      ", commit " VEF_BUILD_COMMIT ")";
      return true;
    }
    if (ext_build_id != VEF_BUILD_ID) {
      error_message =
          "extension and server come from different builds: " +
          describe_builds(ext_build_id, lookup_string_symbol(
                                            handle, VEF_BUILD_COMMIT_SYMBOL)) +
          ". An extension at the unstable protocol loads only on the server "
          "build whose SDK built it";
      return true;
    }
  }

  // Checked after the protocol and build ID, which a failed registration still
  // reports. An extension from another build may fail its own checks of the
  // dev structs, and the build mismatch is then the clearer error.
  if (reg->error_msg != nullptr) {
    error_message =
        std::string("vef_register returned an error: ") + reg->error_msg;
    return true;
  }

  // Establish the invariants every consumer of the registration relies on:
  // funcs[] and types[] hold exactly count non-NULL descriptors, each function
  // descriptor is callable and describable, and each type descriptor is named
  // and decodable. What stays with the per-protocol builders is the
  // protocol-dependent half; see check_vef_registration().
  if (check_vef_registration(reg, error_message)) {
    return true;
  }

  LogVSQL(INFORMATION_LEVEL,
          "Successfully loaded VEF extension '%s' (protocol %d, %d funcs, %d "
          "types)",
          so_path.c_str(), negotiated_protocol, reg->func_count,
          reg->type_count);

  // From here close_vef_extension() owns both cleanups.
  unregister_guard.release();
  dlclose_guard.release();

  registration.registration = reg;
  registration.negotiated_protocol = negotiated_protocol;
  registration.so_path = so_path;
  registration.dlhandle = handle;
  registration.unregister_func = vef_unregister;
  return false;
}

void close_vef_extension(const ExtensionRegistration &registration) {
  if (registration.dlhandle == nullptr) {
    return;
  }

  if (registration.registration != nullptr) {
    vef_unregister_arg_t unregister_arg = {registration.negotiated_protocol};
    LogVSQL(INFORMATION_LEVEL, "Calling vef_unregister for extension '%s'",
            registration.so_path.c_str());
    registration.unregister_func(&unregister_arg, registration.registration);
  }

  dlclose(registration.dlhandle);
}

namespace {

// Registrations the server has taken through the load-hook point, and which
// are therefore owed an unload hook. Tracking it is what keeps the two hooks
// symmetric: an extension the server rejected, or one whose startup aborted
// before run_extension_init_hooks(), must not see an unload it was never told
// about.
std::mutex g_load_hook_mutex;
std::unordered_set<const vef_registration_t *> g_load_hook_done;

// True when the registration carries the hook fields at all. An extension
// built against an older SDK has no such member for us to read, so the
// protocol gates the field rather than the value.
bool has_lifecycle_hooks(const vef_registration_t *reg) {
  return reg != nullptr && reg->protocol >= VEF_PROTOCOL_5;
}

}  // namespace

void run_extension_on_init(const vef_registration_t *reg) {
  if (!has_lifecycle_hooks(reg)) return;
  {
    std::lock_guard<std::mutex> lock(g_load_hook_mutex);
    if (!g_load_hook_done.insert(reg).second) return;
  }
  if (reg->on_init != nullptr) reg->on_init();
}

void run_extension_on_deinit(const vef_registration_t *reg) {
  if (!has_lifecycle_hooks(reg)) return;
  {
    std::lock_guard<std::mutex> lock(g_load_hook_mutex);
    if (g_load_hook_done.erase(reg) == 0) return;
  }
  if (reg->on_deinit != nullptr) reg->on_deinit();
}

bool load_vef_extension(const villagesql::services::PopulateContext &ctx,
                        const std::string &so_path, vef_protocol_t max_protocol,
                        ExtensionRegistration &registration,
                        std::string &error_message) {
  if (open_vef_extension(so_path, max_protocol, registration, error_message)) {
    return true;
  }

  // Populate any capabilities the extension requires.
  if (villagesql::services::populate_capabilities(
          ctx, registration.registration, error_message)) {
    // Roll back any capabilities that were successfully populated before the
    // failure. Mirror the load reason to its unload counterpart.
    villagesql::services::DepopulateContext depop_ctx;
    depop_ctx.reason = ctx.reason == villagesql::services::LoadReason::kStartup
                           ? villagesql::services::UnloadReason::kShutdown
                           : villagesql::services::UnloadReason::kUninstall;
    depop_ctx.thd = ctx.thd;
    // If something the server still references could not be released, leave
    // the library loaded; see depopulate_capabilities().
    if (villagesql::services::depopulate_capabilities(
            depop_ctx, registration.registration)) {
      LogVSQL(WARNING_LEVEL,
              "Keeping '%s' loaded until restart: some of its capabilities "
              "could not be released",
              registration.so_path.c_str());
    } else {
      close_vef_extension(registration);
    }
    registration.so_path.clear();
    registration.dlhandle = nullptr;
    registration.registration = nullptr;
    registration.unregister_func = nullptr;
    return true;
  }

  // Capabilities are live from here, so the extension's own load hook can use
  // them. Nothing has called into the extension's functions yet.
  //
  // Startup is the exception: extensions load from init_server_components(),
  // and the server does not apply persisted system-variable values until well
  // after that, so a hook run here would read declared defaults. The startup
  // path runs the hooks itself once that pass is done (see
  // run_extension_init_hooks() in villagesql/sql/initialize.h).
  if (ctx.reason != villagesql::services::LoadReason::kStartup)
    run_extension_on_init(registration.registration);
  return false;
}

void unload_vef_extension(const villagesql::services::DepopulateContext &ctx,
                          const ExtensionRegistration &registration) {
  if (registration.dlhandle == nullptr) {
    return;
  }

  if (registration.registration != nullptr) {
    // Mirror of load: the unload hook runs while the capabilities it was
    // handed in on_init are still populated.
    run_extension_on_deinit(registration.registration);
    // If something the server still references could not be released, leave
    // the library loaded; see depopulate_capabilities().
    if (villagesql::services::depopulate_capabilities(
            ctx, registration.registration)) {
      LogVSQL(WARNING_LEVEL,
              "Keeping '%s' loaded until restart: some of its capabilities "
              "could not be released",
              registration.so_path.c_str());
      return;
    }
  }

  close_vef_extension(registration);
}

}  // namespace veb
}  // namespace villagesql
