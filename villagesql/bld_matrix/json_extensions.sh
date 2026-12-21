#!/bin/bash
# Copyright (c) 2026 VillageSQL Contributors
#
# Print the bundled extensions as a compact JSON array, one object per entry.
#
# The entries come from an extension lock file when EXT_LOCK names one, and
# from bundled_extensions.txt otherwise. This is the parsed form; it applies no
# filtering. Callers select the entries they want from the array.
#
# Each object:
#   url        — repository URL with any trailing "/" removed
#   branch     — branch or tag; "" for a lock entry that gives only a sha
#   sha        — full commit hash from the lock file; "" for the manifest
#   build      — build tool, "cmake" when the entry omits it
#   path       — subdirectory holding the extension, "" for the repo root
#   extension  — last segment of path, or of url when path is ""
#   name       — extension name, which names its .veb; the lock entry's name,
#                else extension with "-" changed to "_"
#   abis       — ["stable","dev"] unless the entry pins one (abi= in the
#                manifest, abi_status in a lock entry)
#   bundle     — manifest: false only for bundle=false or bundle=no;
#                lock file: always true
#
# Manifest: there is no default branch. An entry that names none — whether it
# stops at the url or goes straight to a key=value option — is an error.
# Unrecognized keys are ignored.
#
# Lock file: a JSON array of entries, each an ext-id (repo, ref, sha, path)
# plus optional properties (name, build_model, abi_status, ...). Unknown
# properties are ignored. These checks need no network and stop the script:
#   - every entry names a repo, and a ref or a sha; a sha is 40 hex digits
#   - no repository appears at two different commits
#   - no two entries share a name
#   - with EXT_LOCK_RELEASE=1, every entry has a sha
# checkout_bundled_extensions.sh checks the rest when it fetches: that a tag
# still names its recorded sha, and, for a release, that every ref is a tag.
#
# Inputs (environment variables, all optional):
#   EXT_LOCK         — path to an extension lock file; when set, it replaces
#                      the manifest
#   EXT_LOCK_RELEASE — 1 to apply the release checks to EXT_LOCK
#   EXTENSIONS_FILE  — path to bundled_extensions.txt
#                      (default: the copy in this script's own source tree)
#
# Testable locally:
#   villagesql/bld_matrix/json_extensions.sh | jq .
#   EXTENSIONS_FILE=/tmp/exts.txt villagesql/bld_matrix/json_extensions.sh
#   EXT_LOCK=villagesql/dev_server/release_lock.json \
#       villagesql/bld_matrix/json_extensions.sh | jq .

set -euo pipefail

MATRIX_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SOURCE_DIR="$(cd "$MATRIX_DIR/../.." && pwd)"
source "$SOURCE_DIR/villagesql/scripts/vsql_script_utils.sh"

if [[ -n "${EXT_LOCK:-}" ]]; then
    if [[ ! -f "$EXT_LOCK" ]]; then
        die "Extension lock file not found: $EXT_LOCK"
    fi
    jq -c --arg release "${EXT_LOCK_RELEASE:-}" '
        if type != "array" then error("lock file is not a JSON array") else . end
        | map(
            (.sha // "") as $sha
            | (.ref // "") as $ref
            | if (.repo // "") == "" then error("lock entry names no repo: \(tojson)")
              elif $ref == "" and $sha == "" then
                error("lock entry names no ref or sha: \(tojson)")
              elif $sha != "" and ($sha | test("^[0-9a-f]{40}$") | not) then
                error("lock entry sha is not a full commit hash: \(tojson)")
              elif $release == "1" and $sha == "" then
                error("release lock entry has no sha: \(tojson)")
              else . end
            | (.repo | rtrimstr("/")) as $url
            | ((.path // ".") | ltrimstr("./") | rtrimstr("/")
               | if . == "." then "" else . end) as $path
            | (if $path != "" then ($path | split("/") | last)
               else ($url | split("/") | last) end) as $extension
            | {
                url:       $url,
                branch:    $ref,
                sha:       $sha,
                build:     (.build_model // "cmake"),
                path:      $path,
                extension: $extension,
                name:      (.name // ($extension | gsub("-"; "_"))),
                abis:      (if .abi_status then [.abi_status] else ["stable","dev"] end),
                bundle:    true
              })
        | (group_by(.url)[]
           | select(map(if .sha != "" then .sha else "ref " + .branch end)
                    | unique | length > 1)
           | error("lock file names \(.[0].url) at more than one commit"))
          , (group_by(.name)[] | select(length > 1)
             | error("lock file names extension \(.[0].name) more than once"))
          , .
        ' "$EXT_LOCK"
    exit
fi

EXTENSIONS_FILE="${EXTENSIONS_FILE:-$SOURCE_DIR/villagesql/dev_server/bundled_extensions.txt}"

if [[ ! -f "$EXTENSIONS_FILE" ]]; then
    die "Extensions list not found: $EXTENSIONS_FILE"
fi

# -n with inputs, rather than a grep prefilter, so that a manifest holding
# nothing but comments yields [] instead of failing the pipeline on grep's
# empty-match exit status.
jq -Rcn '
    [
      inputs
      | gsub("^\\s+|\\s+$"; "")
      | select(length > 0 and (startswith("#") | not))
      | [splits("\\s+")] as $f
      | if (($f[1] // "") | test("^$|=")) then
          error("entry names no branch: \(.)")
        else . end
      | $f[2:] as $opts
      | ($opts | map(select(startswith("build=")) | ltrimstr("build=")) | .[0] //
        "cmake") as $build
      | ($opts | map(select(startswith("path=")) | ltrimstr("path=")) | .[0] // "")
          as $path
      | ($opts | map(select(startswith("abi=")) | ltrimstr("abi=")) | .[0]) as $abi
      | ($opts | map(select(startswith("bundle=")) | ltrimstr("bundle=")) | .[0] //
        "true") as $bundle
      | {
          url:       ($f[0] | rtrimstr("/")),
          branch:    $f[1],
          sha:       "",
          build:     $build,
          path:      $path,
          extension: (if $path != "" then ($path | split("/") | last)
                      else ($f[0] | rtrimstr("/") | split("/") | last) end),
          abis:      (if $abi then [$abi] else ["stable","dev"] end),
          bundle:    ($bundle | ascii_downcase | (. != "false" and . != "no"))
        }
        | .name = (.extension | gsub("-"; "_"))
    ]' "$EXTENSIONS_FILE"
