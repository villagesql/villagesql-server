/* Copyright (c) 2026 VillageSQL Contributors
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU General Public License
 * as published by the Free Software Foundation; either version 2
 * of the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program; if not, see <https://www.gnu.org/licenses/>.
 */

// Unit tests for check_vef_registration(), check_extension_name() and
// check_extension_version().
//
// open_vef_extension() itself needs a real .so, but the checks it runs on the
// registration that vef_register returns are pure, so they are exercised here
// by constructing vef_registration_t structs directly.

#include <gtest/gtest.h>

#include <string>

#include "villagesql/sdk/include/villagesql/abi/types.h"
#include "villagesql/veb/veb_file.h"

namespace villagesql_unittest {

using villagesql::veb::check_extension_name;
using villagesql::veb::check_extension_version;
using villagesql::veb::check_vef_registration;

static void stub_vdf(vef_context_t *, vef_vdf_args_t *, vef_vdf_result_t *) {}

// A well-formed scalar VDF: (STRING) -> INT. Value-initialized and then
// filled in rather than partially designated, so that adding a field to the
// ABI struct does not leave this an incomplete initializer.
static const vef_type_t g_params[] = {{VEF_TYPE_STRING, nullptr}};
static vef_signature_t g_signature = {1, g_params, {VEF_TYPE_INT, nullptr}};

static vef_func_desc_t make_valid_func_desc() {
  vef_func_desc_t fd = {};
  fd.protocol = VEF_PROTOCOL_3;
  fd.name = "vdf_ok";
  fd.signature = &g_signature;
  fd.vdf = stub_vdf;
  return fd;
}
static vef_func_desc_t g_func_desc = make_valid_func_desc();

// A well-formed type descriptor. Only the name and the decode buffer size are
// the registration check's business; the rest is the builders'.
static vef_type_desc_t make_valid_type_desc() {
  vef_type_desc_t td = {};
  td.protocol = VEF_PROTOCOL_3;
  td.name = "type_ok";
  td.persisted_length = 16;
  td.max_decode_buffer_length = 256;
  return td;
}
static vef_type_desc_t g_type_desc = make_valid_type_desc();

static vef_func_desc_t *g_funcs[] = {&g_func_desc};
static vef_type_desc_t *g_types[] = {&g_type_desc};

// Arrays whose second element is missing.
static vef_func_desc_t *g_funcs_hole[] = {&g_func_desc, nullptr};
static vef_type_desc_t *g_types_hole[] = {&g_type_desc, nullptr};

class CheckVefRegistrationTest : public ::testing::Test {
 protected:
  // A registration holding exactly one function descriptor, so a test can
  // damage a copy of the valid descriptor and see what the check makes of it.
  static vef_registration_t with_one_func(vef_func_desc_t *desc,
                                          vef_func_desc_t **slot) {
    *slot = desc;
    vef_registration_t reg = {};
    reg.protocol = VEF_PROTOCOL_3;
    reg.func_count = 1;
    reg.funcs = slot;
    return reg;
  }

  // The same for a single type descriptor.
  static vef_registration_t with_one_type(vef_type_desc_t *desc,
                                          vef_type_desc_t **slot) {
    *slot = desc;
    vef_registration_t reg = {};
    reg.protocol = VEF_PROTOCOL_3;
    reg.type_count = 1;
    reg.types = slot;
    return reg;
  }
};

// ---------------------------------------------------------------------------
// Counts and array pointers
// ---------------------------------------------------------------------------

// An extension that registers nothing leaves both arrays as nullptr, which is
// well formed as long as the counts agree.
TEST_F(CheckVefRegistrationTest, EmptyRegistrationIsWellFormed) {
  vef_registration_t reg = {};
  reg.protocol = VEF_PROTOCOL_3;

  std::string error;
  EXPECT_FALSE(check_vef_registration(&reg, error));
  EXPECT_TRUE(error.empty());
}

TEST_F(CheckVefRegistrationTest, PopulatedRegistrationIsWellFormed) {
  vef_registration_t reg = {};
  reg.protocol = VEF_PROTOCOL_3;
  reg.func_count = 1;
  reg.funcs = g_funcs;
  reg.type_count = 1;
  reg.types = g_types;

  std::string error;
  EXPECT_FALSE(check_vef_registration(&reg, error));
  EXPECT_TRUE(error.empty());
}

TEST_F(CheckVefRegistrationTest, NullFuncsArrayWithNonZeroCountIsError) {
  vef_registration_t reg = {};
  reg.protocol = VEF_PROTOCOL_3;
  reg.func_count = 2;
  reg.funcs = nullptr;

  std::string error;
  EXPECT_TRUE(check_vef_registration(&reg, error));
  EXPECT_NE(error.find("funcs"), std::string::npos) << error;
  EXPECT_NE(error.find("2"), std::string::npos) << error;
}

TEST_F(CheckVefRegistrationTest, NullTypesArrayWithNonZeroCountIsError) {
  vef_registration_t reg = {};
  reg.protocol = VEF_PROTOCOL_3;
  reg.type_count = 3;
  reg.types = nullptr;

  std::string error;
  EXPECT_TRUE(check_vef_registration(&reg, error));
  EXPECT_NE(error.find("types"), std::string::npos) << error;
  EXPECT_NE(error.find("3"), std::string::npos) << error;
}

// A valid funcs array must not mask a nullptr types array.
TEST_F(CheckVefRegistrationTest, NullTypesArrayIsCaughtAfterValidFuncs) {
  vef_registration_t reg = {};
  reg.protocol = VEF_PROTOCOL_3;
  reg.func_count = 1;
  reg.funcs = g_funcs;
  reg.type_count = 1;
  reg.types = nullptr;

  std::string error;
  EXPECT_TRUE(check_vef_registration(&reg, error));
  EXPECT_NE(error.find("types"), std::string::npos) << error;
}

// A zero count with a non-nullptr array is harmless: nothing is indexed.
TEST_F(CheckVefRegistrationTest, ZeroCountWithNonNullArrayIsWellFormed) {
  vef_registration_t reg = {};
  reg.protocol = VEF_PROTOCOL_3;
  reg.func_count = 0;
  reg.funcs = g_funcs;
  reg.type_count = 0;
  reg.types = g_types;

  std::string error;
  EXPECT_FALSE(check_vef_registration(&reg, error));
}

// A v1 extension never sets the capability fields; the check must not care.
TEST_F(CheckVefRegistrationTest, ProtocolV1RegistrationIsWellFormed) {
  vef_registration_t reg = {};
  reg.protocol = VEF_PROTOCOL_1;
  reg.type_count = 1;
  reg.types = g_types;

  std::string error;
  EXPECT_FALSE(check_vef_registration(&reg, error));
}

// ---------------------------------------------------------------------------
// Array elements
// ---------------------------------------------------------------------------

// A nullptr descriptor inside an otherwise valid array: the
// extension_registration system view dereferences these without a check of its
// own.
TEST_F(CheckVefRegistrationTest, NullFuncDescriptorIsError) {
  vef_registration_t reg = {};
  reg.protocol = VEF_PROTOCOL_3;
  reg.func_count = 2;
  reg.funcs = g_funcs_hole;

  std::string error;
  EXPECT_TRUE(check_vef_registration(&reg, error));
  EXPECT_NE(error.find("func descriptor"), std::string::npos) << error;
  EXPECT_NE(error.find("index 1"), std::string::npos) << error;
}

TEST_F(CheckVefRegistrationTest, NullTypeDescriptorIsError) {
  vef_registration_t reg = {};
  reg.protocol = VEF_PROTOCOL_3;
  reg.type_count = 2;
  reg.types = g_types_hole;

  std::string error;
  EXPECT_TRUE(check_vef_registration(&reg, error));
  EXPECT_NE(error.find("type descriptor"), std::string::npos) << error;
  EXPECT_NE(error.find("index 1"), std::string::npos) << error;
}

// A count shorter than the array must not reach the nullptr element past it.
TEST_F(CheckVefRegistrationTest, ElementsPastTheCountAreNotInspected) {
  vef_registration_t reg = {};
  reg.protocol = VEF_PROTOCOL_3;
  reg.func_count = 1;
  reg.funcs = g_funcs_hole;
  reg.type_count = 1;
  reg.types = g_types_hole;

  std::string error;
  EXPECT_FALSE(check_vef_registration(&reg, error));
  EXPECT_TRUE(error.empty());
}

// ---------------------------------------------------------------------------
// Function descriptor contents
// ---------------------------------------------------------------------------

// An unnamed descriptor has to be reported by slot, since there is nothing
// else to call it.
TEST_F(CheckVefRegistrationTest, FuncWithoutNameIsError) {
  vef_func_desc_t desc = g_func_desc;
  desc.name = nullptr;
  vef_func_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_func(&desc, &slot);

  std::string error;
  EXPECT_TRUE(check_vef_registration(&reg, error));
  EXPECT_NE(error.find("no name"), std::string::npos) << error;
  EXPECT_NE(error.find("index 0"), std::string::npos) << error;
}

// vdf_handler calls this pointer once per row with no nullptr check.
TEST_F(CheckVefRegistrationTest, FuncWithoutVdfPointerIsError) {
  vef_func_desc_t desc = g_func_desc;
  desc.vdf = nullptr;
  vef_func_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_func(&desc, &slot);

  std::string error;
  EXPECT_TRUE(check_vef_registration(&reg, error));
  EXPECT_NE(error.find("vdf_ok"), std::string::npos) << error;
  EXPECT_NE(error.find("vdf function pointer"), std::string::npos) << error;
}

// parse_extension_registration() dereferences signature unconditionally.
TEST_F(CheckVefRegistrationTest, FuncWithoutSignatureIsError) {
  vef_func_desc_t desc = g_func_desc;
  desc.signature = nullptr;
  vef_func_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_func(&desc, &slot);

  std::string error;
  EXPECT_TRUE(check_vef_registration(&reg, error));
  EXPECT_NE(error.find("vdf_ok"), std::string::npos) << error;
  EXPECT_NE(error.find("signature"), std::string::npos) << error;
}

TEST_F(CheckVefRegistrationTest, NullParamsArrayWithNonZeroCountIsError) {
  vef_signature_t sig = {2, nullptr, {VEF_TYPE_INT, nullptr}};
  vef_func_desc_t desc = g_func_desc;
  desc.signature = &sig;
  vef_func_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_func(&desc, &slot);

  std::string error;
  EXPECT_TRUE(check_vef_registration(&reg, error));
  EXPECT_NE(error.find("params array is a nullptr"), std::string::npos)
      << error;
  EXPECT_NE(error.find("2"), std::string::npos) << error;
}

// A varargs signature carries the sentinel as its count and params is nullptr;
// neither may be treated as a length or indexed.
TEST_F(CheckVefRegistrationTest, VarargsSignatureIsWellFormed) {
  vef_signature_t sig = {
      VEF_PARAM_VARARGS, nullptr, {VEF_TYPE_STRING, nullptr}};
  vef_func_desc_t desc = g_func_desc;
  desc.signature = &sig;
  vef_func_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_func(&desc, &slot);

  std::string error;
  EXPECT_FALSE(check_vef_registration(&reg, error));
  EXPECT_TRUE(error.empty());
}

TEST_F(CheckVefRegistrationTest, ZeroParamSignatureIsWellFormed) {
  vef_signature_t sig = {0, nullptr, {VEF_TYPE_INT, nullptr}};
  vef_func_desc_t desc = g_func_desc;
  desc.signature = &sig;
  vef_func_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_func(&desc, &slot);

  std::string error;
  EXPECT_FALSE(check_vef_registration(&reg, error));
}

// Resolving a CUSTOM param reads custom_type; outside a debug build the only
// thing standing between a nullptr here and the resolver is this check.
TEST_F(CheckVefRegistrationTest, CustomParamWithoutTypeNameIsError) {
  const vef_type_t params[] = {{VEF_TYPE_STRING, nullptr},
                               {VEF_TYPE_CUSTOM, nullptr}};
  vef_signature_t sig = {2, params, {VEF_TYPE_INT, nullptr}};
  vef_func_desc_t desc = g_func_desc;
  desc.signature = &sig;
  vef_func_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_func(&desc, &slot);

  std::string error;
  EXPECT_TRUE(check_vef_registration(&reg, error));
  EXPECT_NE(error.find("param 2"), std::string::npos) << error;
  EXPECT_NE(error.find("CUSTOM"), std::string::npos) << error;
}

// VEF_TYPE_BINARY exists from VEF_PROTOCOL_5; a descriptor declaring an older
// protocol cannot use it.
TEST_F(CheckVefRegistrationTest, BinaryParamBeforeProtocol5IsError) {
  const vef_type_t params[] = {{VEF_TYPE_BINARY, nullptr}};
  vef_signature_t sig = {1, params, {VEF_TYPE_INT, nullptr}};
  vef_func_desc_t desc = g_func_desc;
  desc.protocol = VEF_PROTOCOL_3;
  desc.signature = &sig;
  vef_func_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_func(&desc, &slot);

  std::string error;
  EXPECT_TRUE(check_vef_registration(&reg, error));
  EXPECT_NE(error.find("param 1"), std::string::npos) << error;
  EXPECT_NE(error.find("type id 4"), std::string::npos) << error;
}

// A call is marshalled at the registration's protocol, so a descriptor
// declaring VEF_PROTOCOL_5 under an older registration cannot use BINARY
// either.
TEST_F(CheckVefRegistrationTest,
       BinaryParamBeforeProtocol5RegistrationIsError) {
  const vef_type_t params[] = {{VEF_TYPE_BINARY, nullptr}};
  vef_signature_t sig = {1, params, {VEF_TYPE_INT, nullptr}};
  vef_func_desc_t desc = g_func_desc;
  desc.protocol = VEF_PROTOCOL_5;
  desc.signature = &sig;
  vef_func_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_func(&desc, &slot);
  ASSERT_EQ(reg.protocol, VEF_PROTOCOL_3);

  std::string error;
  EXPECT_TRUE(check_vef_registration(&reg, error));
  EXPECT_NE(error.find("param 1"), std::string::npos) << error;
  EXPECT_NE(error.find("type id 4"), std::string::npos) << error;
}

TEST_F(CheckVefRegistrationTest, BinaryAtProtocol5IsWellFormed) {
  const vef_type_t params[] = {{VEF_TYPE_BINARY, nullptr}};
  vef_signature_t sig = {1, params, {VEF_TYPE_BINARY, nullptr}};
  vef_func_desc_t desc = g_func_desc;
  desc.protocol = VEF_PROTOCOL_5;
  desc.signature = &sig;
  vef_func_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_func(&desc, &slot);
  reg.protocol = VEF_PROTOCOL_5;

  std::string error;
  EXPECT_FALSE(check_vef_registration(&reg, error)) << error;
}

TEST_F(CheckVefRegistrationTest, UnknownReturnTypeIdIsError) {
  vef_signature_t sig = {0, nullptr, {static_cast<vef_type_id>(99), nullptr}};
  vef_func_desc_t desc = g_func_desc;
  desc.signature = &sig;
  vef_func_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_func(&desc, &slot);

  std::string error;
  EXPECT_TRUE(check_vef_registration(&reg, error));
  EXPECT_NE(error.find("type id 99"), std::string::npos) << error;
}

TEST_F(CheckVefRegistrationTest, CustomReturnTypeWithoutTypeNameIsError) {
  vef_signature_t sig = {0, nullptr, {VEF_TYPE_CUSTOM, nullptr}};
  vef_func_desc_t desc = g_func_desc;
  desc.signature = &sig;
  vef_func_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_func(&desc, &slot);

  std::string error;
  EXPECT_TRUE(check_vef_registration(&reg, error));
  EXPECT_NE(error.find("returns a CUSTOM type"), std::string::npos) << error;
}

TEST_F(CheckVefRegistrationTest, NamedCustomTypesAreWellFormed) {
  const vef_type_t params[] = {{VEF_TYPE_CUSTOM, "point"}};
  vef_signature_t sig = {1, params, {VEF_TYPE_CUSTOM, "point"}};
  vef_func_desc_t desc = g_func_desc;
  desc.signature = &sig;
  vef_func_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_func(&desc, &slot);

  std::string error;
  EXPECT_FALSE(check_vef_registration(&reg, error));
  EXPECT_TRUE(error.empty());
}

// A v1 descriptor leaves every field above buffer_size unset; none of them
// are read here, so it must still pass.
TEST_F(CheckVefRegistrationTest, ProtocolV1FuncDescriptorIsWellFormed) {
  vef_func_desc_t desc = {};
  desc.protocol = VEF_PROTOCOL_1;
  desc.name = "v1_vdf";
  desc.signature = &g_signature;
  desc.vdf = stub_vdf;
  vef_func_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_func(&desc, &slot);
  // A v1 extension declares v1 throughout; the descriptor may not sit below
  // its registration.
  reg.protocol = VEF_PROTOCOL_1;

  std::string error;
  EXPECT_FALSE(check_vef_registration(&reg, error));
}

// A descriptor declaring more than its registration is fine: it is a superset,
// and consumers read only up to the negotiated protocol. The converse with a
// descriptor below its registration is rejected in release, but would assert
// in debug.
TEST_F(CheckVefRegistrationTest, FuncDescriptorAboveRegistrationProtocol) {
  vef_func_desc_t desc = g_func_desc;
  desc.protocol = VEF_PROTOCOL_5;
  vef_func_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_func(&desc, &slot);

  std::string error;
  EXPECT_FALSE(check_vef_registration(&reg, error));
  EXPECT_TRUE(error.empty());
}

// A descriptor declaring VEF_PROTOCOL_1 under a VEF_PROTOCOL_5 registration
// cannot use BINARY: it would be called with the protocol-1 argument layout,
// which has no binary value.
TEST_F(CheckVefRegistrationTest,
       BinaryParamInProtocol1DescriptorUnderProtocol5RegistrationIsError) {
  const vef_type_t params[] = {{VEF_TYPE_BINARY, nullptr}};
  vef_signature_t sig = {1, params, {VEF_TYPE_INT, nullptr}};
  vef_func_desc_t desc = g_func_desc;
  desc.protocol = VEF_PROTOCOL_1;
  desc.signature = &sig;
  vef_func_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_func(&desc, &slot);
  reg.protocol = VEF_PROTOCOL_5;

  std::string error;
#ifdef NDEBUG
  EXPECT_TRUE(check_vef_registration(&reg, error));
  EXPECT_NE(error.find("below the registration's"), std::string::npos) << error;
#else
  EXPECT_DEATH_IF_SUPPORTED(check_vef_registration(&reg, error),
                            "registration->protocol");
#endif
}

// ---------------------------------------------------------------------------
// Type descriptor contents
// ---------------------------------------------------------------------------

// RunUpdatePreCheck reads type names to decide which types a target version
// keeps; an unnamed one is silently skipped there and so reads as dropped.
TEST_F(CheckVefRegistrationTest, TypeWithoutNameIsError) {
  vef_type_desc_t desc = g_type_desc;
  desc.name = nullptr;
  vef_type_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_type(&desc, &slot);

  std::string error;
  EXPECT_TRUE(check_vef_registration(&reg, error));
  EXPECT_NE(error.find("no name"), std::string::npos) << error;
  EXPECT_NE(error.find("index 0"), std::string::npos) << error;
}

// TypeDecoder allocates a buffer of this size and only asserts it is positive.
TEST_F(CheckVefRegistrationTest, ZeroMaxDecodeBufferLengthIsError) {
  vef_type_desc_t desc = g_type_desc;
  desc.max_decode_buffer_length = 0;
  vef_type_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_type(&desc, &slot);

  std::string error;
  EXPECT_TRUE(check_vef_registration(&reg, error));
  EXPECT_NE(error.find("type_ok"), std::string::npos) << error;
  EXPECT_NE(error.find("max_decode_buffer_length"), std::string::npos) << error;
}

// The field is a signed int64 the decoder casts to size_t, so a negative is
// the more dangerous half of the same check.
TEST_F(CheckVefRegistrationTest, NegativeMaxDecodeBufferLengthIsError) {
  vef_type_desc_t desc = g_type_desc;
  desc.max_decode_buffer_length = -1;
  vef_type_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_type(&desc, &slot);

  std::string error;
  EXPECT_TRUE(check_vef_registration(&reg, error));
  EXPECT_NE(error.find("-1"), std::string::npos) << error;
}

// persisted_length's shape is protocol-dependent and belongs to the builders,
// so the registration check must not judge it either way.
TEST_F(CheckVefRegistrationTest, PersistedLengthIsNotJudgedHere) {
  vef_type_desc_t desc = g_type_desc;
  desc.persisted_length = 0;  // a v5 variable-length type declares no footprint
  vef_type_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_type(&desc, &slot);

  std::string error;
  EXPECT_FALSE(check_vef_registration(&reg, error));
  EXPECT_TRUE(error.empty());
}

// A v1 type descriptor sets no field above hash_func; none is read here.
TEST_F(CheckVefRegistrationTest, ProtocolV1TypeDescriptorIsWellFormed) {
  vef_type_desc_t desc = {};
  desc.protocol = VEF_PROTOCOL_1;
  desc.name = "v1_type";
  desc.persisted_length = 8;
  desc.max_decode_buffer_length = 64;
  vef_type_desc_t *slot = nullptr;
  vef_registration_t reg = with_one_type(&desc, &slot);

  std::string error;
  EXPECT_FALSE(check_vef_registration(&reg, error));
}

TEST_F(CheckVefRegistrationTest, NullRegistrationIsError) {
  std::string error;
  EXPECT_TRUE(check_vef_registration(nullptr, error));
  EXPECT_FALSE(error.empty());
}

// Versions are free-form apart from the characters they may use, so common
// schemes other than semver are accepted.
TEST(CheckExtensionVersionTest, AcceptsCommonVersionSchemes) {
  std::string error;
  for (const char *version : {"1", "0.0.2", "1.2.0-rc.1+abc123", "v1.2",
                              "2026.12.22", "1.2-3-gabc", "1_0", "A1"}) {
    EXPECT_FALSE(check_extension_version(version, error)) << version;
  }
}

TEST(CheckExtensionVersionTest, AcceptsSixtyFourCharacters) {
  std::string error;
  EXPECT_FALSE(check_extension_version(std::string(64, '1'), error));
}

TEST(CheckExtensionVersionTest, RejectsEmpty) {
  std::string error;
  EXPECT_TRUE(check_extension_version("", error));
  EXPECT_EQ(error, "Extension version cannot be empty");
}

TEST(CheckExtensionVersionTest, RejectsSixtyFiveCharacters) {
  std::string error;
  EXPECT_TRUE(check_extension_version(std::string(65, '1'), error));
  EXPECT_NE(error.find("exceeds maximum length"), std::string::npos);
}

// The length is in bytes, but the characters are checked first, so a long
// non-ASCII version gets the right reason.
TEST(CheckExtensionVersionTest, RejectsLongNonAsciiAsInvalidCharacter) {
  std::string version;
  for (int i = 0; i < 40; ++i) version += "\xc3\xa9";
  std::string error;
  EXPECT_TRUE(check_extension_version(version, error));
  EXPECT_NE(error.find("invalid character"), std::string::npos) << error;
}

// None of these may become a path component that leaves veb_dir or names a
// hidden or special directory.
TEST(CheckExtensionVersionTest, RejectsPathLikeVersions) {
  std::string error;
  for (const char *version : {".", "..", "../x", "x/..", "1.0/../x", "1.0\\x",
                              ".1", "1.", "-1", "1-", "+1", "1+", "_1", "1_"}) {
    EXPECT_TRUE(check_extension_version(version, error)) << version;
  }
}

TEST(CheckExtensionVersionTest, RejectsCharactersOutsideTheSet) {
  std::string error;
  for (const char *version :
       {"1.0 beta", "1:0", "1*", "1?0", "1\"0", "1<0", "1|0", "1\t0",
        "1\xc3\xa9"
        "0"}) {
    EXPECT_TRUE(check_extension_version(version, error)) << version;
  }
}

TEST(CheckExtensionVersionTest, RejectsEmbeddedNul) {
  std::string error;
  EXPECT_TRUE(check_extension_version(std::string("1\0"
                                                  "0",
                                                  3),
                                      error));
}

TEST(CheckExtensionNameTest, AcceptsValidNames) {
  std::string error;
  for (const char *name : {"a", "vsql_simple", "vsql-cube", "A1"}) {
    EXPECT_FALSE(check_extension_name(name, error)) << name;
  }
}

TEST(CheckExtensionNameTest, RejectsInvalidNames) {
  std::string error;
  for (const char *name :
       {"", "1abc", "_abc", "abc_", "abc-", "a.b", "a/b", "../a", "a b"}) {
    EXPECT_TRUE(check_extension_name(name, error)) << name;
  }
  EXPECT_TRUE(check_extension_name(std::string(65, 'a'), error));
}

}  // namespace villagesql_unittest
