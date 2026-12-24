# Copyright (c) 2026 VillageSQL Contributors
#
# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU General Public License, version 2.0,
# as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License, version 2.0, for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program; if not, write to the Free Software
# Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA

# Generate manifest.json from an extension descriptor (villagesql_extension.json).
#
# Usage:
#   cmake -DDESCRIPTOR=<villagesql_extension.json> -DOUTPUT=<manifest.json>
#         -P VillageSQLGenerateManifest.cmake
#
# manifest.json gets the keys it shares with the descriptor: name, version,
# description, author and license. name and version are required. Needs CMake
# 3.19 or later.

cmake_minimum_required(VERSION 3.19)

if(NOT DESCRIPTOR OR NOT OUTPUT)
  message(FATAL_ERROR "VillageSQLGenerateManifest: DESCRIPTOR and OUTPUT are required")
endif()

file(READ "${DESCRIPTOR}" _json)
string(JSON _type ERROR_VARIABLE _err TYPE "${_json}")
if(_err OR NOT _type STREQUAL "OBJECT")
  message(FATAL_ERROR "${DESCRIPTOR}: not a JSON object ${_err}")
endif()

foreach(_key name version)
  string(JSON _type ERROR_VARIABLE _err TYPE "${_json}" ${_key})
  if(_err OR NOT _type STREQUAL "STRING")
    message(FATAL_ERROR "${DESCRIPTOR}: '${_key}' must be a string")
  endif()
endforeach()

set(_manifest_keys name version description author license)
set(_manifest "${_json}")
string(JSON _count LENGTH "${_json}")
math(EXPR _last "${_count} - 1")
foreach(_i RANGE ${_last})
  string(JSON _key MEMBER "${_json}" ${_i})
  if(NOT _key IN_LIST _manifest_keys)
    string(JSON _manifest REMOVE "${_manifest}" "${_key}")
  endif()
endforeach()

# Rewrite only on change, so an unchanged manifest does not rebuild the .veb.
set(_old "")
if(EXISTS "${OUTPUT}")
  file(READ "${OUTPUT}" _old)
endif()
if(NOT _old STREQUAL "${_manifest}\n")
  file(WRITE "${OUTPUT}" "${_manifest}\n")
endif()
