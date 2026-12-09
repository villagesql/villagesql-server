#!/bin/bash
# Copyright (c) 2026 VillageSQL Contributors
#
# Install freshly built VillageSQL RPMs into a clean container and check that
# the server initializes, starts and answers a query.
#
# This catches what rpmbuild cannot: a Requires that does not resolve on the
# target release, a missing shared library, or a server that will not start
# from the packaged layout.
#
# Environment:
#   IMAGE           Distro image to install into; use the one the RPMs were
#                   built in (default: almalinux:9)
#   DOCKER_PLATFORM Docker --platform, e.g. linux/arm64 (default: the host's)
#   SOURCE_DIR      Source root (default: three levels up from this script)
#
# Usage:
#   packaging/villagesql-rpm/bld_tools/smoke_test_rpms.sh <rpm-dir>

set -euo pipefail

TOOLS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SOURCE_DIR="${SOURCE_DIR:-$(cd "$TOOLS_DIR/../../.." && pwd)}"

source "$SOURCE_DIR/villagesql/scripts/vsql_script_utils.sh"

if [[ "${1:-}" == "--in-container" ]]; then
    # The debug, source and test packages are not needed to run the server.
    RPMS=()
    for f in /rpms/*.rpm; do
        case "$(basename "$f")" in
            *.src.rpm|*-debuginfo-*|*-debugsource-*|villagesql-test-*) ;;
            *) RPMS+=("$f") ;;
        esac
    done
    dnf install -y -q "${RPMS[@]}"

    mysqld --version
    mysqld --initialize-insecure --user=mysql
    mysqld --user=mysql --daemonize --log-error=/var/log/mysqld.log
    for _ in $(seq 1 30); do
        mysqladmin -uroot ping >/dev/null 2>&1 && break
        sleep 1
    done
    if ! mysql -uroot -e "SELECT VERSION()"; then
        cat /var/log/mysqld.log
        exit 1
    fi
    mysqladmin -uroot shutdown
    exit 0
fi

[[ $# -eq 1 ]] || die "Usage: $0 <rpm-dir>"
RPM_DIR="$(cd "$1" && pwd)"
ls "$RPM_DIR"/villagesql-server-*.rpm >/dev/null 2>&1 || \
    die "No villagesql-server RPM in $RPM_DIR"

IMAGE="${IMAGE:-almalinux:9}"
DOCKER_ARGS=(--rm -v "$SOURCE_DIR:/src:ro" -v "$RPM_DIR:/rpms:ro")
if [[ -n "${DOCKER_PLATFORM:-}" ]]; then
    DOCKER_ARGS+=(--platform "$DOCKER_PLATFORM")
fi

log_step "Smoke testing RPMs in $IMAGE"
docker run "${DOCKER_ARGS[@]}" "$IMAGE" \
    /src/packaging/villagesql-rpm/bld_tools/smoke_test_rpms.sh --in-container
