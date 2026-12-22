#!/bin/bash
# Copyright (c) 2026 VillageSQL Contributors
#
# Build VillageSQL RPM packages inside an Enterprise Linux container.
#
# build_rpm.sh needs an RPM-family host: rpmbuild, the BuildRequires of
# packaging/villagesql-rpm/villagesql.spec.in, and GNU coreutils. This wrapper
# supplies all three from a stock distro image, so the packages can be built
# from any host with Docker (macOS included) and are built against the release
# they will be installed on.
#
# The source tree is mounted read-only. Packages land in OUTPUT_DIR on the
# host. Every argument is passed through to build_rpm.sh; for --rebuild, the
# source RPM's directory is mounted too.
#
# Environment:
#   IMAGE           Distro image to build in (default: almalinux:9)
#   DOCKER_PLATFORM Docker --platform, e.g. linux/arm64 (default: the host's)
#   SOURCE_DIR      Source root (default: three levels up from this script)
#   OUTPUT_DIR      Where packages are copied (default: $PWD/rpms)
#   VSQL_PRE_RELEASE_VERSION, SOURCE_DATE_EPOCH
#                   Passed through to build_rpm.sh when set
#
# Usage:
#   packaging/villagesql-rpm/bld_tools/build_rpm_docker.sh [build_rpm.sh options]
#   IMAGE=almalinux:10 packaging/villagesql-rpm/bld_tools/build_rpm_docker.sh --binary-only
#   IMAGE=almalinux:10 packaging/villagesql-rpm/bld_tools/build_rpm_docker.sh --rebuild <file.src.rpm>

set -euo pipefail

TOOLS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SOURCE_DIR="${SOURCE_DIR:-$(cd "$TOOLS_DIR/../../.." && pwd)}"

source "$SOURCE_DIR/villagesql/scripts/vsql_script_utils.sh"

# Inside the container: install the toolchain and build dependencies, then hand
# off to build_rpm.sh. Not meant to be called directly.
if [[ "${1:-}" == "--in-container" ]]; then
    shift
    log_step "Installing build tools"
    dnf install -y -q dnf-plugins-core rpm-build git jq tar gzip findutils
    # Several BuildRequires (libtirpc-devel, rpcgen) are only in CodeReady
    # Linux Builder.
    dnf config-manager --set-enabled crb

    # A source RPM needs no build dependencies. A binary build needs those of
    # the spec it builds: the one in the given source RPM, or the template's,
    # generated first because the template itself does not parse. Read them
    # from the spec, not from the source RPM's header: the header holds them as
    # resolved on the release that built it, so the gcc-toolset-12 an EL9-built
    # source RPM names would be asked of EL10 too.
    BUILD_FROM=""
    case " $* " in
        *" --spec-only "*|*" --srpm "*) ;;
        *" --rebuild "*)
            ARGS=("$@")
            for i in "${!ARGS[@]}"; do
                if [[ "${ARGS[$i]}" == "--rebuild" ]]; then
                    rpm -i --define "_topdir $HOME/rpmbuild" "${ARGS[$((i + 1))]}"
                fi
            done
            BUILD_FROM="$HOME/rpmbuild/SPECS/villagesql.spec"
            ;;
        *)
            SOURCE_DIR=/src /src/packaging/villagesql-rpm/bld_tools/build_rpm.sh --spec-only
            BUILD_FROM="$HOME/rpmbuild/SPECS/villagesql.spec"
            ;;
    esac
    if [[ -n "$BUILD_FROM" ]]; then
        log_step "Installing build dependencies"
        dnf builddep -y "$BUILD_FROM"
    fi

    SOURCE_DIR=/src OUTPUT_DIR=/out \
        /src/packaging/villagesql-rpm/bld_tools/build_rpm.sh "$@"
    if [[ -n "${HOST_UID:-}" ]]; then
        chown -R "$HOST_UID:$HOST_GID" /out
    fi
    exit 0
fi

command -v docker >/dev/null || die "docker not found"

IMAGE="${IMAGE:-almalinux:9}"
OUTPUT_DIR="${OUTPUT_DIR:-$PWD/rpms}"
mkdir -p "$OUTPUT_DIR"
OUTPUT_DIR="$(cd "$OUTPUT_DIR" && pwd)"

DOCKER_ARGS=(--rm
    -v "$SOURCE_DIR:/src:ro"
    -v "$OUTPUT_DIR:/out"
    -e HOST_UID="$(id -u)" -e HOST_GID="$(id -g)")
if [[ -n "${DOCKER_PLATFORM:-}" ]]; then
    DOCKER_ARGS+=(--platform "$DOCKER_PLATFORM")
fi
# Pass these only when set: build_rpm.sh tells unset VSQL_PRE_RELEASE_VERSION
# (use the VSQL_VERSION file) apart from empty (a release build).
for v in VSQL_PRE_RELEASE_VERSION SOURCE_DATE_EPOCH; do
    if [[ "${!v+set}" == "set" ]]; then
        DOCKER_ARGS+=(-e "$v=${!v}")
    fi
done

# Mount the --rebuild source RPM's directory and name the file by its path in
# the container. Every other argument passes through as given.
BUILD_ARGS=()
while [[ $# -gt 0 ]]; do
    if [[ "$1" == "--rebuild" ]]; then
        SRPM_DIR="$(cd "$(dirname "${2:?--rebuild needs a .src.rpm file}")" && pwd)"
        DOCKER_ARGS+=(-v "$SRPM_DIR:/srpm:ro")
        BUILD_ARGS+=(--rebuild "/srpm/$(basename "$2")")
        shift 2
    else
        BUILD_ARGS+=("$1")
        shift
    fi
done

log_step "Building RPMs in $IMAGE"
log_info "Source directory:    $SOURCE_DIR"
log_info "Output directory:    $OUTPUT_DIR"
docker run "${DOCKER_ARGS[@]}" "$IMAGE" \
    /src/packaging/villagesql-rpm/bld_tools/build_rpm_docker.sh --in-container \
    ${BUILD_ARGS[@]+"${BUILD_ARGS[@]}"}
