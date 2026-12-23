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

# update_protocol_test 1.0.0, built against the stable v5 SDK. The test builds
# 1.1.0 from the same source with the dev SDK, so an update moves PTYPE to a
# newer protocol.

cmake_minimum_required(VERSION 3.16)
project(update_protocol_test)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(VillageSQLExtensionFramework REQUIRED)

include_directories(${VillageSQLExtensionFramework_INCLUDE_DIR})
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../../../std_data)

add_library(update_protocol_test_lib SHARED src/extension.cc)

target_compile_options(update_protocol_test_lib PRIVATE -fPIC)

VEF_CREATE_VEB(
  NAME update_protocol_test
  LIBRARY_TARGET update_protocol_test_lib
  MANIFEST ${CMAKE_CURRENT_SOURCE_DIR}/manifest.json
)
