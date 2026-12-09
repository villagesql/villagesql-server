#!/bin/bash
# Copyright (c) 2026 VillageSQL Contributors
#
# Print the RPM package targets VillageSQL publishes, as a compact JSON array.
#
# This is the whole set; it applies no filtering. Callers select the rows they
# want from the array.
#
# Each object:
#   distro  — distro label, used to name artifacts, e.g. el9
#   image   — Docker image the packages are built and tested in
#   arch    — RPM architecture of the packages, e.g. x86_64
#   runner  — GitHub Actions runs-on value: a label array for a self-hosted
#             runner, a plain string for a GitHub-hosted one
#
# The runner must be native to arch and have docker. The packages are always
# built natively, never under QEMU emulation, because compiling the server
# under emulation takes hours.
#
# Packages are built per release because the Requires rpm generates name the
# library versions of the release they were built on (glibc, OpenSSL), so an
# RPM built on one release does not install on another.
#
# The objects are written out by hand below, one per line, and jq assembles
# them into the array. Add a target by adding a line.
#
# Testable locally:
#   packaging/villagesql-rpm/bld_tools/json_rpm.sh | jq .

set -euo pipefail

jq -sc . <<'TARGETS'
{"distro":"el9","image":"almalinux:9","arch":"x86_64","runner":"ubuntu-24.04"}
{"distro":"el9","image":"almalinux:9","arch":"aarch64","runner":"ubuntu-24.04-arm"}
{"distro":"el10","image":"almalinux:10","arch":"x86_64","runner":"ubuntu-24.04"}
{"distro":"el10","image":"almalinux:10","arch":"aarch64","runner":"ubuntu-24.04-arm"}
TARGETS
