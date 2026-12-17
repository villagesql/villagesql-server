// Copyright (c) 2026 VillageSQL Contributors
//
// This program is free software; you can redistribute it and/or
// modify it under the terms of the GNU General Public License
// as published by the Free Software Foundation; either version 2
// of the License, or (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program; if not, see <https://www.gnu.org/licenses/>.

#ifndef VILLAGESQL_DETAIL_EXCEPTIONS_H
#define VILLAGESQL_DETAIL_EXCEPTIONS_H

#include <exception>

// NOTE: The following two macros are "decorated" when used to
// emphasize variable scoping.  The TRY macro is followed
// " {".  The CATCH macro is preceded by "} " and followed
// ";".  All of the decorations are redundant.  Again,
// the purpose is to highlight variable scoping between.

// clang-format off
#define VDF_EXCEPTIONS_TRY try {

#define VDF_EXCEPTIONS_CATCH(result__)                      \
  }                                                         \
  catch (const std::exception &ex) {                        \
    if (VEF_PROTOCOL_5 <= ctx->protocol) {                  \
      (result__)->type = VEF_RESULT_ERROR;                  \
      if (nullptr != (result__)->error_msg) {               \
        snprintf((result__)->error_msg, VEF_MAX_ERROR_LEN,  \
                 "VDF threw an exception (%s)", ex.what()); \
      }                                                     \
    }                                                       \
  }                                                         \
  catch (...) {                                             \
    if (VEF_PROTOCOL_5 <= ctx->protocol) {                  \
      (result__)->type = VEF_RESULT_ERROR;                  \
      if (nullptr != (result__)->error_msg) {               \
        snprintf((result__)->error_msg, VEF_MAX_ERROR_LEN,  \
                 "VDF threw an exception");                 \
      }                                                     \
    }                                                       \
  }

#define VDF_EXCEPTIONS_TRY_NO_RESULT                        \
  char VDF_EXCEPTIONS_MSG[VEF_MAX_ERROR_LEN];               \
  VDF_EXCEPTIONS_MSG[0] = '\0';                             \
  bool VDF_EXCEPTIONS_FLAG{false};                          \
  try {

#define VDF_EXCEPTIONS_CATCH_NO_RESULT                      \
  }                                                         \
  catch (const std::exception &ex) {                        \
    VDF_EXCEPTIONS_FLAG = true;                             \
    snprintf(VDF_EXCEPTIONS_MSG, VEF_MAX_ERROR_LEN,         \
             "VDF threw an exception (%s)", ex.what());     \
  }                                                         \
  catch (...) {                                             \
    VDF_EXCEPTIONS_FLAG = true;                             \
    snprintf(VDF_EXCEPTIONS_MSG, VEF_MAX_ERROR_LEN,         \
             "VDF threw an exception");                     \
  }

// clang-format on

#endif  // VILLAGESQL_DETAIL_EXCEPTIONS_H
