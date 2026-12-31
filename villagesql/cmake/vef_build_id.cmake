# Copyright (c) 2026 VillageSQL Contributors
#
# This program is free software; you can redistribute it and/or
# modify it under the terms of the GNU General Public License
# as published by the Free Software Foundation; either version 2
# of the License, or (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program; if not, see <https://www.gnu.org/licenses/>.

# Computes the VEF build ID, which names the server build a dev extension loads
# on. It is a truncated SHA-256 of `git ls-tree -r HEAD`, limited to what goes
# into the server (see the exclusion list below). A change to tooling, tests or
# extensions leaves it alone, so it does not force extensions to be rebuilt.
# The listing holds each file's path, mode and blob hash, so it needs no history
# and works in a shallow clone. Uncommitted changes do not count.
#
# Configure includes this file and calls vsql_vef_build_id(). Builds that
# stage the source without .git (the Docker image, the Debian and RPM packages)
# run it on the checkout first:
#
#   cmake -DSRC_DIR=<checkout> -P villagesql/cmake/vef_build_id.cmake
#
# prints two lines, VEF_BUILD_ID=<id> and VEF_BUILD_COMMIT=<sha>. The packages
# write them to a VEF_BUILD_ID file at the top of the staged source. The Docker
# image passes them to configure as -D options.

# The exclusion list, as regexes matched against "\t<path>" in each line of the
# listing. What remains is the server and the plugins it loads, never an
# extension. A path not listed counts, so a new directory changes the ID by
# default. Top-level scripts/ stays in, because it holds SQL compiled into the
# server. villagesql/sdk/ stays in, because the server compiles its ABI headers.
set(VSQL_VEF_BUILD_ID_EXCLUDES
  # Dotfiles and dot directories, at any depth.
  "\t(\\.|.*/\\.)"
  "\\.md$"
  # Docs and tooling.
  "\t(OWNERS|README|README\\.MySQL|LICENSE)$"
  "\t(Doxyfile-ignored|Doxyfile\\.in|run_doxygen\\.cmake)$"
  "\t(doxygen_resources|Docs|contributing-guide|man|docker|packaging)/"
  "\tvillagesql/(bld_matrix|bld_tools|villint|dev_server)/"
  # Tests.
  "\t(mysql-test|unittest|testclients)/"
  # Extensions, and the frozen SDK snapshots only extensions compile.
  "\tvillagesql/(examples|test-extensions|stable_sdk)/"
  # Programs and libraries other than the server.
  "\t(client|router|libmysql|support-files)/"
)

# Sets <out_id> and <out_commit> in the caller's scope from the git checkout at
# <src_dir>. Fails if git or the checkout is missing.
function(vsql_vef_build_id src_dir out_id out_commit)
  find_package(Git QUIET)
  if(NOT GIT_EXECUTABLE)
    message(FATAL_ERROR
      "The VEF build ID needs git. Without a git checkout, compute it with "
      "villagesql/cmake/vef_build_id.cmake where git is available, and pass "
      "it as -DVEF_BUILD_ID and -DVEF_BUILD_COMMIT or in a VEF_BUILD_ID file.")
  endif()
  # A source tree without .git may sit inside some other checkout, so require
  # the top of the checkout to be the source tree itself.
  execute_process(
    COMMAND ${GIT_EXECUTABLE} -C "${src_dir}" rev-parse --show-toplevel HEAD
    OUTPUT_VARIABLE _out
    RESULT_VARIABLE _rc
    OUTPUT_STRIP_TRAILING_WHITESPACE
    ERROR_QUIET)
  string(REPLACE "\n" ";" _out "${_out}")
  list(LENGTH _out _len)
  if(_rc EQUAL 0 AND _len EQUAL 2)
    list(GET _out 0 _toplevel)
    list(GET _out 1 _commit)
    get_filename_component(_toplevel "${_toplevel}" REALPATH)
    get_filename_component(_src_real "${src_dir}" REALPATH)
  endif()
  if(NOT _rc EQUAL 0 OR NOT _len EQUAL 2 OR
     NOT _toplevel STREQUAL _src_real)
    message(FATAL_ERROR
      "The VEF build ID needs a git checkout, and ${src_dir} is not the top "
      "of one. Compute it with villagesql/cmake/vef_build_id.cmake where git "
      "is available, and pass it as -DVEF_BUILD_ID and -DVEF_BUILD_COMMIT or "
      "in a VEF_BUILD_ID file.")
  endif()
  execute_process(
    COMMAND ${GIT_EXECUTABLE} -C "${src_dir}" ls-tree -r --full-tree HEAD
    OUTPUT_VARIABLE _listing
    RESULT_VARIABLE _rc
    ERROR_VARIABLE _err
    OUTPUT_STRIP_TRAILING_WHITESPACE)
  if(NOT _rc EQUAL 0 OR _listing STREQUAL "")
    message(FATAL_ERROR "git ls-tree failed for the VEF build ID: ${_err}")
  endif()

  # Split into a list of lines. Characters that are special in a CMake list are
  # replaced first, the same way every time, so the hash stays stable.
  string(REPLACE "[" "<lb>" _listing "${_listing}")
  string(REPLACE "]" "<rb>" _listing "${_listing}")
  string(REPLACE ";" "<sc>" _listing "${_listing}")
  string(REPLACE "\n" ";" _lines "${_listing}")
  foreach(_exclude IN LISTS VSQL_VEF_BUILD_ID_EXCLUDES)
    list(FILTER _lines EXCLUDE REGEX "${_exclude}")
  endforeach()
  list(JOIN _lines "\n" _kept)
  string(SHA256 _hash "${_kept}")
  string(SUBSTRING "${_hash}" 0 16 _id)
  set(${out_id} "${_id}" PARENT_SCOPE)
  set(${out_commit} "${_commit}" PARENT_SCOPE)
endfunction()

if(CMAKE_SCRIPT_MODE_FILE STREQUAL CMAKE_CURRENT_LIST_FILE)
  if(NOT SRC_DIR)
    message(FATAL_ERROR "Pass -DSRC_DIR=<git checkout>")
  endif()
  vsql_vef_build_id("${SRC_DIR}" _id _commit)
  execute_process(COMMAND ${CMAKE_COMMAND} -E echo "VEF_BUILD_ID=${_id}")
  execute_process(COMMAND ${CMAKE_COMMAND} -E echo "VEF_BUILD_COMMIT=${_commit}")
endif()
