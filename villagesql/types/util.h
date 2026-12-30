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

#ifndef VILLAGESQL_TYPES_UTIL_H_
#define VILLAGESQL_TYPES_UTIL_H_

#include <stddef.h>
#include <memory>
#include <optional>
#include <string_view>
#include <vector>

#include "lex_string.h"
#include "my_inttypes.h"
#include "sql/dd/string_type.h"
#include "sql/enum_query_type.h"
#include "sql/field.h"
#include "sql/sql_array.h"
#include "sql_string.h"
#include "villagesql/schema/descriptor/type_context.h"
#include "villagesql/schema/tmp_metadata.h"
#include "villagesql/sdk/include/villagesql/abi/types.h"

class Create_field;
class Field;
struct handlerton;
struct HA_CREATE_INFO;
class Item;
class Item_func;
class Item_param;
enum class enum_sp_type;
class KEY;
class KEY_CREATE_INFO;
class KEY_PART_INFO;
struct MEM_ROOT;
struct ORDER;
class sp_pcontext;
template <typename T>
class SQL_I_List;
class THD;
struct TABLE_SHARE;
struct TABLE;
class Table_ref;
template <typename T>
class List;
template <typename T>
class mem_root_deque;
class String;

namespace villagesql {

class IndexContext;
class IndexProfileDescriptor;

// Whether the victionary can have custom columns, or custom indexes, for a
// table: TABLE_SHARE::vsql_custom_columns and vsql_custom_indexes.
// MaybeInjectCustomType and MaybeInjectCustomIndex each set theirs the first
// time they look while the share is filled, so that a table without any costs
// one victionary lookup, not one per column and per index. A share is filled
// by one thread before any other can see it, and is rebuilt when the table's
// definition changes, so the answer holds for the life of the share.
//
// UNCHECKED must stay 0: TABLE_SHARE value-initializes the members to it.
enum class CustomMetadataCheck : uint8_t {
  UNCHECKED = 0,
  // The victionary has none for this table.
  NONE = 1,
  // It has some, or the session has uncommitted changes that may add some:
  // look each column or index up.
  MAYBE = 2,
};

// Check if Field should be marked as a custom type by checking the
// VictionaryClient. If the Field is supposed to be a custom type, then fill the
// internal TypeContext appropriately to refer to the type information and the
// given mem_root. Checks uncommitted column metadata for the THD first before
// falling back to committed data.
extern bool MaybeInjectCustomType(THD *thd, TABLE_SHARE &share, Field *field);

// Check if a KEY represents a custom index by looking up the VictionaryClient.
// If found, sets keyinfo->custom_index_context (an IndexContext scoped to
// share.mem_root) and sets custom_index_profile on each KEY_PART_INFO from
// the per-column IndexColumnEntry profile bindings.
// Only operates on committed entries (existing tables opened from DD).
// With use_alter_target, or for an ALTER TABLE rebuild (#sql-xxx) table, the
// key is resolved under the ALTER's target name set by
// SetAlterTargetForCustomIndexes instead of the share's name.
// Returns true on error, false on success (including when not a custom index).
extern bool MaybeInjectCustomIndex(THD *thd, TABLE_SHARE &share, KEY *keyinfo,
                                   bool use_alter_target = false);

class CustomSpParamsCache;

// Injects custom TypeContexts into SP variable fields for a stored procedure
// by looking up villagesql.custom_sp_params. Restores custom type information
// that was lost when MySQL normalized SP variable types (e.g. COMPLEX ->
// varbinary(16)) in the data dictionary. Also syncs the TypeContext into the
// Item wrappers so SP body statements see the correct type.
// pctx provides the variable definitions; fields is the TABLE field array;
// var_items is the Item wrapper array. type_refs receives a shared_ptr for each
// injected TypeContext and must remain alive as long as the fields reference
// it. had_custom_params is set to true when the SP has at least one
// custom-typed param, false when it has none. cache keeps what was injected
// for CustomSpParamsCache::Reattach on later calls of the same SP; it is
// created only for an SP with custom-typed params. Returns false on success,
// true on error.
extern bool InjectCustomSpParams(
    const char *db_name, const char *sp_name, const sp_pcontext *pctx,
    Field **fields, Bounds_checked_array<Item *> var_items,
    std::vector<std::shared_ptr<const TypeContext>> &type_refs,
    bool *had_custom_params, std::unique_ptr<CustomSpParamsCache> &cache);

// The TypeContexts InjectCustomSpParams attached to an SP's variables, kept so
// that later calls of the same SP re-attach them without reading the
// victionary, the custom_sp_params lookup, the name matching or parsing the
// type parameters. The references are weak: they keep no TypeContext alive, so
// UNINSTALL EXTENSION sees the same uses as before. The cache is used only
// while the victionary generation (VictionaryGeneration()) is the one read
// when it was filled. Not thread safe: one instance per SP, used by one
// thread at a time.
class CustomSpParamsCache {
 public:
  // Re-attaches the kept TypeContexts to fields and var_items and appends
  // them to type_refs. Returns true, with nothing attached or appended, if the
  // cache is empty or stale or a TypeContext no longer exists; the caller then
  // calls InjectCustomSpParams().
  bool Reattach(
      Field **fields, Bounds_checked_array<Item *> var_items,
      std::vector<std::shared_ptr<const TypeContext>> &type_refs) const;

 private:
  friend bool InjectCustomSpParams(
      const char *db_name, const char *sp_name, const sp_pcontext *pctx,
      Field **fields, Bounds_checked_array<Item *> var_items,
      std::vector<std::shared_ptr<const TypeContext>> &type_refs,
      bool *had_custom_params, std::unique_ptr<CustomSpParamsCache> &cache);

  struct Ref {
    uint field_idx;
    std::weak_ptr<const TypeContext> type_context;
  };
  std::vector<Ref> m_refs;
  uint64_t m_generation{0};
};

// The variable table a stored routine keeps between calls, so that a call
// does not create and destroy it (sp_rcontext::init_var_table). The table
// lives on the cache's own MEM_ROOT, as long as the routine (sp_head). It is
// reused only while the victionary generation (VictionaryGeneration()) is the
// one read when it was created, since custom-type fields keep TypeContext and
// encoder pointers, and never by two executions at once. Every variable is
// assigned before it is read (DECLARE assigns its DEFAULT or NULL; parameters
// are bound by the caller), so a reused table only needs its NULL flags reset
// and its blob buffers freed. Not thread safe: one instance per routine and
// context, used by one thread at a time.
class SpVarTableCache {
 public:
  SpVarTableCache() = default;
  SpVarTableCache(const SpVarTableCache &) = delete;
  SpVarTableCache &operator=(const SpVarTableCache &) = delete;
  ~SpVarTableCache();  // drops the kept table

  // Returns the cache in *slot, creating it on first use; nullptr if slot is
  // nullptr (a context that keeps no table).
  static SpVarTableCache *Get(std::unique_ptr<SpVarTableCache> *slot);

  // Returns the variable table for ctx: the kept one if it is free and
  // current; else a new one, kept on the cache's root (or, if the kept table
  // is in use, a plain one on thd->mem_root). nullptr on error.
  TABLE *Acquire(THD *thd, const sp_pcontext *ctx);

  // Takes back a table this cache handed out (a stale one is dropped).
  // Returns false if the table is not the kept one; the caller then destroys
  // it as before.
  bool Release(TABLE *table);

 private:
  TABLE *Create(THD *thd, const sp_pcontext *ctx, bool keep);
  void Drop();

  TABLE *m_table{nullptr};
  std::unique_ptr<MEM_ROOT> m_root;
  uint64_t m_generation{0};
  bool m_in_use{false};
};

// Builds a parameter string with fully qualified custom type names for all
// parameters in root_ctx. If any parameter has a custom type, writes the result
// into *out using thd->strmake for the backing memory. Leaves *out unchanged if
// no custom types are present.
extern void BuildQualifiedParamsString(THD *thd, enum_sp_type sp_type,
                                       const sp_pcontext *root_ctx,
                                       LEX_STRING *out);

// Looks up just the TypeDescriptor for a (possibly extension-qualified) type
// name. Returns false on success and true on internal failure.
// If the type isn't known the function returns false (success) with result
// nullptr. A found descriptor is referenced until mem_root is cleared, so
// UNINSTALL EXTENSION refuses to remove it while the caller uses it. Pass the
// MEM_ROOT the caller acquires the type's TypeContext on, so the two
// references live equally long.
extern bool ResolveTypeDescriptor(std::string_view extension_name,
                                  std::string_view type_name,
                                  MEM_ROOT &mem_root,
                                  const TypeDescriptor *&result);

// Acquires (create if necessary) the cached TypeContext for an already
// resolved TypeDescriptor and its concrete parameters. The descriptor must be
// non-null (typically obtained from ResolveTypeDescriptor). The mem_root scopes
// the cleanup of the TypeContext. Returns false on success and true on failure.
extern bool AcquireOrCreateTypeContext(const TypeDescriptor *descriptor,
                                       const TypeParameters &parameters,
                                       MEM_ROOT &mem_root,
                                       const TypeContext *&result);

// Resolves a (possibly extension-qualified) type name with these parameters
// to its TypeContext, creating the context if needed. The common case, a
// context that already exists, takes no lock; creating one waits for other
// victionary writers. Returns false on success and true on failure; an
// unknown type is success with result nullptr. The mem_root scopes the cleanup
// of the TypeContext. Used by function binding; declared here for unit tests.
extern bool ResolveTypeToContext(std::string_view extension_name,
                                 std::string_view type_name,
                                 const TypeParameters &parameters,
                                 MEM_ROOT &mem_root,
                                 const TypeContext *&result);

// Returns the name of the type with these parameters as SHOW CREATE TABLE
// prints it: "ext.type", "ext.type(N)" when the type's int_to_params turns N
// back into exactly these parameters, or "ext.type('k1=v1,k2=v2,...')". The
// caller must hold a victionary read guard or write guard for the whole call,
// because the descriptor and the extension functions it calls are only valid
// while one is held.
extern std::string BuildQualifiedName(const TypeDescriptor &descriptor,
                                      const TypeParameters &parameters);

// Sets out to the name of a custom column's type as SHOW CREATE TABLE prints
// it, e.g. "vsql_tvector.TVECTOR(3)", from the column's
// villagesql.custom_columns row. Takes the name from the type's TypeContext if
// it is in the type cache, and otherwise builds it without creating the
// TypeContext. Returns true in case of error.
extern bool GetCustomTypeName(const std::string &extension_name,
                              const std::string &type_name,
                              const std::string &extension_version,
                              const std::string &parameters_json,
                              std::string *out);

// Verify that the storage engine is InnoDB; otherwise, report an error naming
// the operation ("create table", "alter table").
// Returns false on success and true on error.
extern bool EnsureEngineIsInnodb(const handlerton *hton, const char *operation);

// Pre-populate session-local temporary metadata from the create list so that
// MaybeInjectCustomType can inject type contexts during open_table_from_share
// (which calls unpack_value_generator before AnnotateCustomColumnsInTmpTable
// runs). Must be called before open_table_uncached for temporary tables.
// Returns true on error (e.g. extension uninstalled concurrently).
extern bool PrepareTmpTableCustomColumns(THD *thd, const char *db,
                                         const char *table_name,
                                         Alter_info *alter_info,
                                         const HA_CREATE_INFO *create_info);

// Copy custom type contexts from Create_field list to corresponding Fields in
// a temporary TABLE, and update session metadata with shared_ptr-owned entries
// so subsequent opens of the same table can find the type context. Replaces
// PrepareTmpTableCustomColumns entries (net-zero refcount change).
// Returns true on error (e.g. extension uninstalled concurrently).
extern bool AnnotateCustomColumnsInTmpTable(THD *thd, TABLE *table,
                                            List<Create_field> &create_fields);

// Remove session metadata entries for a user-created temporary table,
// dropping shared_ptr refcounts to allow extension uninstall.
extern void RemoveTmpTableMetadata(THD *thd, const std::string &db,
                                   const std::string &table_name);
extern void RemoveTmpTableMetadata(THD *thd, TABLE *table);

// Take the session metadata entries of a temporary table out of the session
// map, keeping their references, so that closing the table does not remove
// them. Put them back with RestoreTmpTableMetadata before reopening the table.
extern TmpMetadata::Columns TakeTmpTableMetadata(THD *thd, TABLE *table);
extern void RestoreTmpTableMetadata(THD *thd, TmpMetadata::Columns &&columns);

// Populate thd->villagesql_alter_custom_fields with pointers to custom-typed
// Create_fields from alter_info->create_list. Called from create_table_impl
// after mysql_prepare_alter_table has finalized the create_list.
extern bool PrepareAlterCustomFields(THD *thd, const Alter_info *alter_info,
                                     const HA_CREATE_INFO *create_info);

// Stash the (db, table) name the altered table carries once the ALTER
// completes on the THD, so MaybeInjectCustomIndex can resolve the #sql-xxx
// rebuild table's custom indexes against the victionary under that name.
// Called from mysql_alter_table before the rebuild table is opened.
extern void SetAlterTargetForCustomIndexes(THD *thd, const char *db,
                                           const char *table_name);

// Carry a custom (USING EXTENDED) index's type and extension names from the old
// key's IndexContext onto key_create_info, so key_create_info.is_custom_index()
// stays true for the rebuilt key (the names are copied onto thd->mem_root).
// No-op when key_info is not a custom index. Returns true on error (OOM, with
// my_error raised), false on success.
extern bool MaybeCarryCustomIndexForRebuild(THD *thd, const KEY *key_info,
                                            KEY_CREATE_INFO *key_create_info);

// Carry a custom index key part's profile name and extension from the old key
// part onto out_profile and out_profile_extension (copied onto thd->mem_root),
// so the rebuilt key part keeps its profile instead of falling back to the
// default one. Leaves both empty when key_part has no profile. Returns true on
// error, false on success.
extern bool MaybeCarryCustomKeyPartProfileForRebuild(
    THD *thd, const KEY_PART_INFO *key_part, LEX_CSTRING *out_profile,
    LEX_CSTRING *out_profile_extension);

// Clear thd->villagesql_alter_custom_fields and the alter target name stash.
extern void ClearAlterCustomContext(THD *thd);

// Check if any column in a create_list has a custom type.
// Used to determine if we need to regenerate the CREATE TABLE statement
// for binlogging (to ensure fully qualified type names are used).
extern bool HasCustomTypeColumns(const List<Create_field> &create_list);

// Why an encode for a custom type field produced no value. Only meaningful
// when EncodeStringForField returned nullptr.
enum class EncodeStatus {
  // The encode called set_null(): store SQL NULL for this field.
  kNull,
  // The encode produced nothing usable, most often because the input did not
  // parse as this type. Nothing is final: the caller decides whether this is
  // an error, and reports it.
  kBadValue,
  // The encode called error(): the statement fails with the extension's own
  // message, already raised. Propagate the failure without adding another.
  kErrorRaised,
  // Out of memory, already reported. Kept apart from kErrorRaised so callers
  // can return TYPE_ERR_OOM for it alone.
  kOom,
};

// Encodes a string for storage in a custom type field, with error reporting.
// The string is the value's text form, converted to utf8mb4; in the binary
// charset it must already be valid UTF-8. The TypeContext and field name are
// taken from the field itself.
// Returns the encoded String*, or nullptr with status saying why. On kBadValue
// a warning has been pushed, so the caller only has to decide whether to
// promote it to an error.
extern String *EncodeStringForField(Field *field, const String &from,
                                    EncodeStatus &status);

// Creates field's encoder if it has none yet. A copy of field made afterwards
// (Field::clone, new_field, new_key_field) shares it.
//
// Required before storing a value without a custom type into a short-lived
// copy of a regular table's field (for example through a store_key built per
// statement): otherwise the copy allocates its own encoder on TABLE::mem_root,
// which is freed only when the table leaves the cache, so memory grows with
// every statement. Debug builds assert on that.
// Returns true on error (my_error called).
extern bool EnsureTypeEncoder(Field *field);

// Decode [data, data+len) for the given TypeContext without caching any state.
// Use this for one-shot decodes outside the row-reading hot path (e.g. query
// printing). Returns false on success, true on failure. On OOM, my_error is
// called; decode failures are silent (caller gets true but no error is set).
extern bool DecodeStringUncached(const TypeContext &tc, const String &from,
                                 String *out);

// Decode the field's current value into out. Returns false on success. On
// failure returns true; error already reported via villagesql_error (or
// my_error for OOM).
extern bool DecodeStringForField(const Field *field, String *out);

// Decode binary data from [data, data+len) into out for a custom type item.
// Returns false on success. On failure returns true; error already reported
// via villagesql_error (or my_error for OOM).
extern bool DecodeStringForItem(Item *item, const String &from, String *out);

// Appends "extension_name.type_name" to the given String.
extern void AppendFullyQualifiedName(const TypeContext &tc, String *out);

// Appends the custom index profile bound to a key part, as
// " extension_name.profile_name", for SHOW CREATE TABLE.
extern void AppendCustomIndexProfile(const THD *thd,
                                     const IndexProfileDescriptor *profile,
                                     String *out);

// Appends " USING EXTENDED(extension_name.index_type_name)" for a custom
// index, followed by " WITH (key = value, ...)" when it was instantiated with
// parameters. Appends nothing when index_ctx is nullptr (a regular key).
extern void AppendCustomIndexType(const THD *thd, const IndexContext *index_ctx,
                                  String *out);

// Compute hash for a custom type value. Returns nullopt if no custom hash is
// registered for this type (binary hash is safe in that case).
extern std::optional<size_t> TryComputeHash(const TypeContext &tc,
                                            const uchar *data, size_t len);

template <typename T>
inline std::optional<size_t> TryComputeHash(const T &obj, const uchar *data,
                                            size_t len) {
  if (!obj.has_type_context()) return std::nullopt;
  return TryComputeHash(*obj.get_type_context(), data, len);
}

// Inject custom type context into a string Item and encode it for comparison
// This is used to "poison" string literals with custom type information when
// they are compared against custom type columns (e.g., WHERE col = '(1,2)')
// Only affects STRING_ITEM and HEX_BIN_ITEM types without existing type context
// Returns false on success, true on error (my_error already called if needed)
extern bool InjectAndEncodeCustomType(Item *item, const TypeContext &tc);

// Give an item the custom type of the value it holds, nullptr for none. An
// item with a custom type has the field type and width of the type's backing
// field.
extern void SetItemCustomType(Item *item, const TypeContext *tc);

// For a custom type field's value from val_external_str() that is in the
// binary form: replaces it with its hex literal, "0x...", which reads back as
// that form, and returns true. Otherwise returns false and leaves it as it is.
// A value in the binary charset is in the binary form (PrimaryFormCharset()).
extern bool CustomValueToHexLiteral(const Field *field, String *value);

// Append a value encoded by InjectAndEncodeCustomType as a literal that parses
// back to the same value: its primary form (TypeDecoder::decode()) as a hex
// literal when that is the binary form, else as text, quoted and escaped. A
// value in the binary charset is in the binary form (PrimaryFormCharset()).
extern void PrintEncodedLiteral(const TypeContext &tc, const String &encoded,
                                enum_query_type query_type, String *out);

// Template version that works with both Item and Field types
// Both Item and Field have has_type_context() and get_type_context() methods
// Overload for TypeContext with binary data
inline int CompareCustomType(const TypeContext &tc, const uchar *data1,
                             size_t len1, const uchar *data2, size_t len2) {
  return tc.compare_op().invoke(data1, len1, data2, len2);
}

template <typename T>
std::optional<int> TryCompareCustomType(const T *obj, const uchar *data1,
                                        size_t len1, const uchar *data2,
                                        size_t len2) {
  if (obj == nullptr || !obj->has_type_context()) {
    return std::nullopt;
  }

  return CompareCustomType(*obj->get_type_context(), data1, len1, data2, len2);
}

// Template overload for comparing two String objects with custom type context
template <typename T>
std::optional<int> TryCompareCustomType(const T *obj, const String &str1,
                                        const String &str2) {
  if (obj == nullptr || !obj->has_type_context()) {
    return std::nullopt;
  }

  return CompareCustomType(
      *obj->get_type_context(), pointer_cast<const uchar *>(str1.ptr()),
      str1.length(), pointer_cast<const uchar *>(str2.ptr()), str2.length());
}

// Overload for comparing two String objects with TypeContext directly
inline std::optional<int> TryCompareCustomType(const TypeContext *tc,
                                               const String &str1,
                                               const String &str2) {
  if (tc == nullptr) {
    return std::nullopt;
  }

  return CompareCustomType(
      *tc, pointer_cast<const uchar *>(str1.ptr()), str1.length(),
      pointer_cast<const uchar *>(str2.ptr()), str2.length());
}

// Compare two binary buffers using custom comparison if item has custom type,
// otherwise falls back to memcmp. Handles sort direction (reverse) internally
// because direct mem comparison lays out the memory taking reverse order into
// account.
// Returns comparison result (<0, 0, >0) suitable for sorting
int CustomMemCompare(const Item *item, const uchar *data1, size_t len1,
                     const uchar *data2, size_t len2, size_t min_len,
                     bool reverse);

// Validate custom type compatibility for UNION operations.
// Checks if the accumulator (Item_aggregate_type) and incoming item have
// compatible custom types. Propagates type context to the accumulator as
// needed. Allows NULL items to be compatible with custom types.
// If neither item has a custom type, returns false immediately (no validation
// needed). Returns false on success, true on error (and reports the error).
bool MaybeValidateUnionTypeCompatibility(Item *accumulator, Item *item);

// Validate and cast custom type comparisons for comparison operators (=, <, >,
// etc). If neither item has a custom type, returns false immediately (no
// validation needed). Otherwise:
// 1. Both have custom types -> check compatibility, error if incompatible
// 2. One has custom type, other can be implicitly cast -> cast to custom type
// 3. One has custom type, other cannot be cast -> error
// Whether an item can be implicitly cast is determined by
// CanImplicitlyCastToCustom. May modify items (inject type context and encode
// string literals). Returns false on success, true on error (and reports the
// error).
bool MaybeValidateAndCastCustomTypeComparison(Item &left, Item &right,
                                              const char *operation_name);

// Get custom type context if Items have compatible custom types
// Returns TypeContext* if one or both Items have compatible custom types
// Returns nullptr if no custom types or if custom types are incompatible
// For Arg_comparator::set_compare_func - sets up custom comparison if possible
const TypeContext *GetCompatibleCustomType(const Item &item1,
                                           const Item &item2);

// Check if an Item value can be stored in a custom type field
// The field param must already be a custom type (i.e. field->has_type_context()
// returns true)
// Used by Item::save_in_field() to validate type conversions for
// INSERT/UPDATE
// Returns true if storage is allowed, false if it should be blocked
// It only allows:
// 1. Items with compatible custom type context (same type)
// 2. String literals that can be encoded by the custom type
extern bool CanStoreInCustomField(const Item *item, const Field *field);

// Stores a custom-typed item in a field without a custom type: NULL is stored
// as NULL, and any other value is an error that asks for an explicit
// conversion.
extern type_conversion_status StoreCustomValueInNonCustomField(
    Item *item, Field *field, bool no_conversions);

// Validates storing an Item into a custom type Field and generates appropriate
// error message if validation fails.
// Returns false on success (validation passes), true on error (validation
// fails, error already reported).
extern bool ValidateAndReportCustomFieldStore(const Item *item,
                                              const Field *field);

// Copy custom type field data directly between fields with the same type.
// REQUIRES: from must have a custom type (has_type_context() == true).
// Returns false if copy was performed successfully or an error was generated,
// true if the types are incompatible and caller should fall back to normal
// copy logic. Custom types stored as binary data in VARCHAR fields need special
// handling to avoid charset conversion which would corrupt the data.
// If to does not have a custom type, generates an error with readable format.
extern bool TryCopyCustomTypeField(const Field *from, Field *to);

// Function pointer type for field copy operations (matches
// Copy_field::Copy_func).
using FieldCopyFunc = void(Copy_field *, const Field *, Field *);

// Returns the appropriate copy function for copying from a custom type field.
// from must have a custom type context.
extern FieldCopyFunc *GetCopyFunc(const Field *from, const Field *to);

// Encode a string field value and store it in a custom type field.
// This enables CTEs and subqueries with string values to work with custom
// types:
//   INSERT INTO t1 WITH cte AS (SELECT '(1,2)' AS val) SELECT * FROM cte
// REQUIRES: from_field has no custom type context, to_field has custom type
// context, and the source produces a string result.
extern type_conversion_status TryEncodeStringFieldToCustom(Field *from_field,
                                                           Field *to_field);

// Encode and store a hex or bit literal's value into a custom type field, as
// the type's binary form: an error for a type without an encode from it.
// Returns appropriate type_conversion_status for the result.
extern type_conversion_status EncodeAndStoreBinaryFormToCustomField(
    const String &value, Field *field);

// Encode and store a string value into a custom type field during EXECUTE,
// reading the parameter's bytes in the charset they arrived in. A value that
// is already encoded for the type (see SetParamValueType) is stored as it is.
// Returns appropriate type_conversion_status for the result.
extern type_conversion_status ParamEncodeAndStoreCustomField(
    const Item_param *param, const String &str_value, Field *field);

// Encode a string value for a custom type parameter, reporting errors
// appropriately. The TypeContext and item name are taken from the parameter
// itself. A value that is already encoded for the type (see
// SetParamValueType) is returned as it is. Returns encoded String* on success,
// nullptr on error (with error reported). Sets null_value to true on error.
extern String *EncodeStringForCustomParam(Item_param *param, String &str_value,
                                          bool &null_value);

// Called when EXECUTE gives a `?` the string value of a user variable. A
// variable that holds a value of a custom type gives the value its type: the
// value is then already encoded for the type. tc is the variable's type, or
// nullptr. The `?` keeps the type until its statement ends. Returns true on
// error.
extern bool SetParamValueType(THD *thd, Item_param *param,
                              const TypeContext *tc);

// Called when a `?` that has a value is resolved, at a repreparation. A value
// of a custom type gives the `?` that type, for as long as the prepared
// statement keeps its resolution. Returns true on error.
extern bool SetParamTypeFromValue(THD *thd, Item_param *param);

// Called before EXECUTE runs a prepared statement. Returns true when the
// custom type of a `?`'s value is not the type the `?` was resolved with, or
// the `?` took its type from an earlier value and this value has none. The
// statement is then reprepared, so the `?` has the type of its value.
extern bool ParamTypeDiffersFromValue(const Item_param *param);

// The value of a `?` as EXECUTE writes it in the statement it logs. A value
// of a custom type is written in the form its type reads, so the logged
// statement gives the same value. Any other value is written as it is.
// buffer holds the written form if it is not the value.
extern const String *ParamValueForQuery(const Item_param *param,
                                        const String &value, String *buffer);

// Called when a procedure hands an OUT or INOUT parameter back through a `?`.
// If the procedure's variable has a custom type, the `?` gets that type too.
// The value is not encoded, whatever value EXECUTE gave the `?`.
//   thd      - the session; the `?` keeps the type until its statement ends.
//   param    - the `?`.
//   proc_var - the procedure's variable.
//   text_cs  - the charset of the variable's value as text. The text is
//              already stored in the `?`, but marked as binary, and the `?`
//              needs the real charset to encode the text with the type.
// Returns true on error.
extern bool MaybeSetOutParamCustomType(THD *thd, Item_param *param,
                                       Item *proc_var,
                                       const CHARSET_INFO *text_cs);

// Called when a `?` is reset after EXECUTE. Clears the type that
// MaybeSetOutParamCustomType gave to an OUT or INOUT `?`, so the next
// EXECUTE binds a new value to a `?` with no type.
extern void MaybeClearOutParamTypeContext(Item_param *param);

// Store intrinsic default value for a NOT NULL custom field receiving NULL via
// INSERT/UPDATE IGNORE or LOAD DATA IGNORE.
// Returns TYPE_OK on success. On failure (no intrinsic default registered),
// sets a user-visible error and returns TYPE_ERR_BAD_VALUE.
extern type_conversion_status StoreCustomFieldIntrinsicDefault(Field *field);

// Handle an encode that produced no value, for a caller that stores into a
// field and returns a type_conversion_status. Writes the field so a row kept
// under IGNORE or in non-strict mode can still be read back, and returns the
// status for the caller to propagate.
//
// kNull and kBadValue are treated differently. kNull is a value the encode
// chose, so the field takes SQL NULL and a NOT NULL column is reported as it
// would be for an explicit NULL. kBadValue is input the encode could not
// parse, so the field takes the type's intrinsic default whatever the
// column's nullability, as a built-in stores 0 or '' for the same.
extern type_conversion_status HandleFailedEncode(Field *field,
                                                 EncodeStatus status,
                                                 bool no_conversions);

// Encode and store a string value into a custom type field during LOAD DATA /
// LOAD XML, applying strict/non-strict/IGNORE semantics. Returns true on error.
extern bool LoadEncodeAndStoreCustomField(THD *thd, Field *field,
                                          const String &input_str);

// Check if a function is allowed to operate on custom types for the given type
// context
// Returns true if function is allowed, false if it should be blocked
extern bool IsFuncAllowedWithCustom(THD *thd, Item_func *func,
                                    const TypeContext &tc);

// Returns true if an Item can be implicitly cast to a custom type field, and
// false otherwise. We only allow implicit casts for Items that fall into an
// allowlisted category.
extern bool CanImplicitlyCastToCustom(const Item *item);

// Injects the TypeContext tc into the item if it can be implicitly cast to the
// type represented by tc. If item is already custom, then it is checked for
// compatibility with tc.
// Returns true if there is an error (e.g. incompatible types) as a consequence,
// or false on success (including the implicit cast is skipped).
extern bool TryImplicitCastToCustom(Item *item, const TypeContext &tc);

// Check custom type usage for a single Item
// Validates that incompatible custom types aren't used together
// Returns false on success, true on error (with my_error already called)
extern bool CheckCustomTypeUsage(Item *item, THD *thd);

// The VEF type of a VDF argument: VEF_TYPE_CUSTOM when the Item carries a
// TypeContext, otherwise derived from its SQL result type.
extern vef_type_id InferArgTypeId(const Item *item);

// The charset of a VDF value of type `id`: utf8mb4 for STRING, the text a VDF
// reads and returns, and binary, the bytes unconverted, for any other type.
extern const CHARSET_INFO *VdfValueCharset(vef_type_id id);

// Raises ER_INVALID_CHARACTER_STRING for the `length` bytes at `s`, which are
// not valid in `cs` or have no utf8mb4 equivalent.
extern void ReportInvalidCharacterString(const CHARSET_INFO *cs, const char *s,
                                         size_t length);

// Read arg as a VDF parameter of type `id` reads it: converted to utf8mb4 for
// STRING, the bytes as they are for any other type. Unlike eval_string_arg(),
// this never relabels arg's own value. Returns nullptr for NULL or on error,
// as eval_string_arg() does.
extern String *ReadVdfValue(vef_type_id id, Item *arg, String *buffer);

// Reports a VDF result that was truncated when stored into a temporary table.
//
// A VDF that declares no max_result_length gets a result type sized from its
// arguments, so its value can be longer than the temporary table column that
// holds it. MySQL usually fills such a table with its truncation reporting
// off (a recursive CTE in strict mode is an exception: it turns reporting on),
// and then Field::store() truncates the value without an error or warning.
//
// Call this after storing `item` into `field`, passing the status the store
// returned. It reports only when all of these hold:
// - the store truncated the value;
// - Field::store() did not report the truncation itself, because MySQL's
//   truncation reporting (check_for_truncated_fields) was off;
// - `field` belongs to a temporary table;
// - `item` is a VDF or contains one.
//
// It reports the truncation the way a store into a real table would:
// ER_DATA_TOO_LONG in strict mode outside IGNORE, and a WARN_DATA_TRUNCATED
// warning otherwise. The caller checks thd->is_error() afterwards.
extern void MaybeReportVdfResultTruncation(Item *item, Field *field,
                                           type_conversion_status status);

// True if `item` is, or contains, a prepared-statement parameter that has no
// value yet (usually at PREPARE).
extern bool HasPSParamWithoutValue(Item *item);

// Validate VDF arguments against function signature and convert string
// constants to custom types where appropriate. Applies type disambiguation
// rules to the arguments (args of the same custom type share params) to resolve
// unknown type parameters. If out_return_params is non-null and the return type
// is a parameterized custom type, writes the resolved TypeParameters for the
// return type (inferred from args via the rule that the return parameters are
// the same as those matching arguements of the same abstract type).
// When a bind_and_check_types hook is provided, that hook replaces the
// otherwise automatically applied type disambiguation rules. Sets
// *out_bind_hook_postponed when the bind hook could not be run yet (see
// DeferUntilReprepare); the call is then left unchecked and the
// return params unknown. Returns false on success, true on error.
extern bool ValidateAndConvertVDFArguments(
    THD *thd, const char *func_name, std::string_view extension_name,
    uint arg_count, Item **args, const vef_signature_t *signature,
    TypeParameters *out_return_params,
    const vef_bind_types_func_t bind_and_check, vef_context_t &ctx,
    bool *out_bind_hook_postponed);

// For a check that cannot be made yet. Returns true at the first PREPARE of a
// statement: it has no values for its `?` markers, so custom type params that
// depend on one, e.g. those of TVECTOR::from_string(?), are unknown. It then
// marks the statement to be prepared again at every EXECUTE, with the values
// bound, so the check runs then; the caller accepts the unknown params and
// leaves the check. Returns false otherwise, and the check must be made now.
//
// A statement calling a VDF is prepared once and reused by every EXECUTE
// unless something marks it with MarkVdfStatementForReprepare.
extern bool DeferUntilReprepare(THD *thd);

// Marks the statement being prepared to be prepared again at every EXECUTE.
extern void MarkVdfStatementForReprepare(THD *thd);

// Set the return type_context on a VDF result Item if it returns a custom type.
// If return_params is non-null, uses those params instead of empty ones.
extern void SetVDFReturnTypeContext(THD *thd, std::string_view extension_name,
                                    const vef_signature_t *signature,
                                    Item *result_item,
                                    const TypeParameters *return_params);

// Acquire a client-managed reference to a TypeContext.
// Returns a shared_ptr that the caller is responsible for releasing.
// If source_tc is null, returns an empty shared_ptr.
extern std::shared_ptr<const TypeContext> AcquireTypeContextClientManaged(
    const TypeContext *source_tc);

// Acquire a client-managed reference to an IndexContext.
// Returns a shared_ptr that the caller is responsible for releasing.
// If source_ic is null, returns an empty shared_ptr.
extern std::shared_ptr<const IndexContext> AcquireIndexContextClientManaged(
    const IndexContext *source_ic);

// Acquire a client-managed reference to an IndexProfileDescriptor.
// Returns a shared_ptr that the caller is responsible for releasing.
// If source_ipd is null, returns an empty shared_ptr.
extern std::shared_ptr<const IndexProfileDescriptor>
AcquireIndexProfileDescriptorClientManaged(
    const IndexProfileDescriptor *source_ipd);

}  // namespace villagesql

#endif  // VILLAGESQL_TYPES_UTIL_H_
