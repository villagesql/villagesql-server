#!/bin/bash
# Copyright (c) 2026 VillageSQL Contributors
# Checkout the sources for bundled VillageSQL extensions.
#
# Usage: checkout_bundled_extensions.sh <ext_dir> [extension] [include_unbundled]
#
# <ext_dir>:        Path for checked out extensions.  Should exist before calling.
# [extension]:      Optional extension name to clone only one extension (e.g.
#                   vsql-ai). Specify "" to clone every extension in the manifest.
# [include_unbundled]: 0/no (default) to skip bundle=false extensions, 1/yes to
#                   clone them too. They ship with no dev server, but are still
#                   built and tested (e.g. by the sanitizer workflow).
#
# The manifest is parsed by villagesql/bld_matrix/json_extensions.sh, which
# reads villagesql/dev_server/bundled_extensions.txt from this script's own
# source tree, or the extension lock file named by EXT_LOCK.
#
# An entry with a sha (lock files) is fetched at exactly that commit. When the
# entry also names a ref, the ref must still be a tag that names the sha; a
# moved tag is an error. A ref that is not a tag is a branch, which is an error
# with EXT_LOCK_RELEASE=1. An entry without a sha clones its branch or tag.
# Extensions that share a repository share one clone.
#
# Env vars:
#   EXT_LOCK         - extension lock file to use instead of the manifest
#   EXT_LOCK_RELEASE - 1 to apply the release checks to EXT_LOCK

set -euo pipefail

EXTENSION_CLONES_DIR="${1:?Usage: $0 <ext_dir> [<ext_filter>] [include_unbundled]}"
EXTENSION_FILTER="${2:-}"
INCLUDE_UNBUNDLED="${3:-no}"

TOOLS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SOURCE_DIR="$(cd "$TOOLS_DIR/../.." && pwd)"

source "$SOURCE_DIR/villagesql/scripts/vsql_script_utils.sh"

case "$INCLUDE_UNBUNDLED" in
    1|yes) INCLUDE_UNBUNDLED=yes ;;
    0|no|"") INCLUDE_UNBUNDLED=no ;;
    *) die "Invalid include_unbundled: $INCLUDE_UNBUNDLED (expected 0/no or 1/yes)" ;;
esac

if [[ ! -d "$EXTENSION_CLONES_DIR" ]]; then
    die "Extension directory not found: $EXTENSION_CLONES_DIR (mkdir first)"
fi

# Print the commit a tag names, past any annotated tag object, or nothing when
# the repository has no such tag.
remote_tag_sha() {
    local source="$1" tag="$2"
    git ls-remote --tags "$source" "refs/tags/$tag" "refs/tags/$tag^{}" \
        | awk -v t="refs/tags/$tag" '
            $2 == t "^{}" { peeled = $1 }
            $2 == t       { plain = $1 }
            END           { print (peeled != "" ? peeled : plain) }'
}

# Check that an entry's ref may be used with its sha.
check_ref() {
    local source="$1" ref="$2" sha="$3" tag_sha
    [[ -z "$ref" ]] && return 0
    tag_sha="$(remote_tag_sha "$source" "$ref")"
    if [[ -n "$tag_sha" ]]; then
        if [[ "$tag_sha" != "$sha" ]]; then
            log_error "Tag $ref of $source names $tag_sha, not $sha (moved tag)"
            return 1
        fi
    elif [[ "${EXT_LOCK_RELEASE:-}" == "1" ]]; then
        log_error "Ref $ref of $source is not a tag; a release needs tags"
        return 1
    fi
}

# Fetch one commit into a new clone and check it out. Fall back to a full
# fetch for a source that refuses to serve a commit by hash.
checkout_sha() {
    local source="$1" sha="$2" dir="$3"
    git init -q "$dir" || return 1
    git -C "$dir" remote add origin "$source" || return 1
    if ! git -C "$dir" fetch -q --depth=1 origin "$sha" 2>&1; then
        log_warn "Fetching $sha alone failed; fetching all of $source"
        git -C "$dir" fetch -q origin 2>&1 || return 1
    fi
    git -C "$dir" -c advice.detachedHead=false checkout -q "$sha" 2>&1
}

# One tab-separated row per manifest entry the filter keeps. Collected up front,
# rather than piped into the loop, so a manifest error stops the script here.
# An empty branch or sha prints as "-": read merges consecutive tabs, so an
# empty field would shift the columns after it.
ENTRIES="$("$SOURCE_DIR/villagesql/bld_matrix/json_extensions.sh" \
    | jq -r --arg f "$EXTENSION_FILTER" '
        .[]
        | select($f == "" or .extension == $f)
        | [.extension, .url, (.branch | if . == "" then "-" else . end), .build,
           (.bundle | tostring), (.sha | if . == "" then "-" else . end)]
        | @tsv')"

CLONED=0
FAILED=0
CLONE_DIRS=""

while IFS=$'\t' read -r EXTENSION SOURCE BRANCH BUILD_TOOL BUNDLE SHA; do
    [[ -z "$EXTENSION" ]] && continue
    [[ "$BRANCH" == "-" ]] && BRANCH=""
    [[ "$SHA" == "-" ]] && SHA=""

    # This script builds with cmake. Skip entries that use another build tool
    # such as cargo. The real issue is that we try to clone the rust-sdk
    # multiple times, leading to an error.
    # TODO(villagesql-rust): Let's consider doing a bigger rework of the
    # extension build system to support multiple build tools, but for now we just
    # skip non-cmake extensions.
    if [[ "$BUILD_TOOL" != "cmake" ]]; then
        log_info "Skipping $EXTENSION (build=$BUILD_TOOL not supported here)"
        continue
    fi

    if [[ "$INCLUDE_UNBUNDLED" == "no" && "$BUNDLE" == "false" ]]; then
        log_info "Skipping $EXTENSION (bundle=false)"
        continue
    fi

    log_step "Cloning $EXTENSION ($SOURCE @ ${BRANCH:-$SHA})"

    # The clone is named for the repo, not the extension, since one repo can
    # hold several extensions. build_bundled_extensions.sh expects that name.
    CLONE_DIR="$EXTENSION_CLONES_DIR/${SOURCE##*/}"

    # json_extensions.sh allows one commit per repository, so a repository
    # cloned for an earlier entry already holds this one.
    if [[ "$CLONE_DIRS" == *$'\n'"$CLONE_DIR"$'\n'* ]]; then
        log_info "$EXTENSION shares the clone at $CLONE_DIR"
        continue
    fi

    # git clone accepts both remote URLs and local filesystem paths
    if [[ -n "$SHA" ]]; then
        if ! check_ref "$SOURCE" "$BRANCH" "$SHA" \
                || ! checkout_sha "$SOURCE" "$SHA" "$CLONE_DIR"; then
            log_error "Failed to check out $SOURCE at $SHA"
            FAILED=$((FAILED + 1))
            continue
        fi
    elif ! git clone --depth=1 --branch "$BRANCH" "$SOURCE" "$CLONE_DIR" 2>&1; then
        log_error "Failed to clone $SOURCE"
        FAILED=$((FAILED + 1))
        continue
    fi
    CLONE_DIRS="${CLONE_DIRS:-$'\n'}$CLONE_DIR"$'\n'

    CLONED=$((CLONED + 1))
done <<< "$ENTRIES"

echo ""
if [[ -n "$EXTENSION_FILTER" && $CLONED -eq 0 && $FAILED -eq 0 ]]; then
    die "'$EXTENSION_FILTER' matched no extension to clone"
fi
echo "Extensions cloned: $CLONED, failed: $FAILED"
[[ $FAILED -eq 0 ]] || exit 1
