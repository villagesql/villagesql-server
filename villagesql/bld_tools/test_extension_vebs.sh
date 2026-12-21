#!/bin/bash
# Copyright (c) 2026 VillageSQL Contributors
# Run MTR test suites for bundled extensions against a VillageSQL build.
#
# Usage: test_extension_vebs.sh <build_dir> <extension_clones_dir>
#
# <build_dir>:   The VillageSQL build directory (output of build_ci.sh). mysqld
#                must be present at runtime_output_directory/mysqld within this
#                directory.
# <extension_clones_dir>: Directory of cloned extension repos (one subdir per
#                         extension), produced by checkout_bundled_extensions.sh.
#
# Without EXT_LOCK, every clone in <extension_clones_dir> is tested. With it,
# the cmake extensions the lock file lists are tested, each from its path in
# its repository's clone; checkout_bundled_extensions.sh clones only those.
#
# Before you run this script, make sure to run build_bundled_extensions.sh, and
# have it copy the built .veb files to <build_dir>/veb_output_directory.
#
# Extension test convention: each extension repo must have a mysql-test/ directory
# at its root, structured as a single MTR suite (t/ and r/ subdirectories). This
# directory is temporarily mounted as mysql-test/suite/<extension-name>/ in the
# source tree while tests run, then removed on exit.
#
# Env vars:
#   EXT_LOCK         - extension lock file naming the extensions to test
#   MTR_EXTRA_FLAGS  - additional mysql-test-run.pl flags appended verbatim
#                      (e.g. --sanitize for a sanitized build, or
#                      --valgrind for a WITH_VALGRIND=1 build).
#   MTR_MAX_PARALLEL - cap on MTR workers. Read by mysql-test-run.pl itself;
#                      set it when each worker is expensive (valgrind).
#   MTR_RETRY        - --retry value. Defaults to 0 (no retries); raise it when
#                      the run is prone to infrastructure flakes (sanitizers).

set -e

TOOLS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SOURCE_DIR="$(cd "$TOOLS_DIR/../.." && pwd)"

source "$SOURCE_DIR/villagesql/scripts/vsql_script_utils.sh"

BUILD_DIR="${1:?Usage: $0 <build_dir> <extension_clones_dir>}"
EXTENSION_CLONES_DIR="${2:?Usage: $0 <build_dir> <extension_clones_dir>}"

MTR_SUITE_DIR="$SOURCE_DIR/mysql-test/suite"
MYSQLD="$BUILD_DIR/runtime_output_directory/mysqld"
MTR="$SOURCE_DIR/mysql-test/mysql-test-run.pl"

[[ -x "$MYSQLD" ]] || die "mysqld not found at $MYSQLD"
[[ -f "$MTR" ]]    || die "mysql-test-run.pl not found at $MTR"
[[ -d "$EXTENSION_CLONES_DIR" ]] || die "Sources directory not found: $EXTENSION_CLONES_DIR"

# Collect suites to run and stage them in the source tree temporarily.
# Cleanup removes only the directories we created.
STAGED=()
cleanup() {
    for name in "${STAGED[@]:-}"; do
        [[ -n "$name" ]] && rm -rf "$MTR_SUITE_DIR/$name"
    done
}
trap cleanup EXIT

# One "<suite name><tab><extension dir>" row per extension to test.
if [[ -n "${EXT_LOCK:-}" ]]; then
    ENTRIES="$("$SOURCE_DIR/villagesql/bld_matrix/json_extensions.sh")"
    SUITE_DIRS="$(jq -r --arg d "$EXTENSION_CLONES_DIR" '
        .[]
        | select(.build == "cmake")
        | [.extension,
           "\($d)/\(.url | split("/") | last)\(if .path != "" then "/" + .path else "" end)"]
        | @tsv' <<< "$ENTRIES")"
else
    SUITE_DIRS=""
    for ext_dir in "$EXTENSION_CLONES_DIR"/*/; do
        [[ -d "$ext_dir" ]] || continue
        SUITE_DIRS+="$(basename "$ext_dir")"$'\t'"${ext_dir%/}"$'\n'
    done
fi

SUITES=""
while IFS=$'\t' read -r name ext_dir; do
    [[ -n "$name" ]] || continue
    if [[ ! -d "$ext_dir" ]]; then
        die "$name: not checked out at $ext_dir"
    fi

    if [[ ! -d "$ext_dir/mysql-test" ]]; then
        log_warn "$name: no mysql-test/ directory, skipping tests"
        continue
    fi

    log_info "Staging test suite: $name"
    cp -r "$ext_dir/mysql-test" "$MTR_SUITE_DIR/$name"
    STAGED+=("$name")
    SUITES="${SUITES:+$SUITES,}$name"
done <<< "$SUITE_DIRS"

if [[ -z "$SUITES" ]]; then
    log_info "No extension test suites found, skipping."
    exit 0
fi

log_step "Running extension MTR suites: $SUITES"

# 'auto' rather than a literal core count: mysql-test-run.pl resolves auto to
# the CPU count and only then applies the MTR_MAX_PARALLEL cap. A literal
# bypasses that cap, which matters when every worker runs mysqld under valgrind.
MTR_FLAGS=(
    "--suite=$SUITES"
    "--nounit-tests"
    "--parallel=auto"
    "--force"
    "--retry=${MTR_RETRY:-0}"
)

if [[ -n "${MTR_EXTRA_FLAGS:-}" ]]; then
    MTR_FLAGS+=($MTR_EXTRA_FLAGS)
fi

log_info "MTR flags: ${MTR_FLAGS[*]}"

# MTR must be invoked from its own directory; MTR_BINDIR tells it where to
# find the built mysqld and client binaries. Setting MTR_BINDIR also relocates
# MTR's default vardir to $BUILD_DIR/mysql-test/var instead of the source tree,
# so the CI steps that upload logs on failure glob that path.
#
# --force: continue past individual test failures so all suites are exercised
# and all failures are visible in one run.
cd "$SOURCE_DIR/mysql-test"
MTR_EXIT=0
MTR_BINDIR="$BUILD_DIR" perl mysql-test-run.pl "${MTR_FLAGS[@]}" || MTR_EXIT=$?

if [[ $MTR_EXIT -ne 0 ]]; then
    log_error "Extension tests failed (see above for details)"
    exit $MTR_EXIT
fi

log_info "All extension tests passed"
