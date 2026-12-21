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

#include <gtest/gtest.h>

#include <chrono>
#include <future>
#include <thread>

#include "mysql/strings/m_ctype.h"
#include "sql/mysqld.h"
#include "sql/strfunc.h"
#include "unittest/gunit/temptable/mock_field_varstring.h"
#include "unittest/gunit/test_utils.h"
#include "villagesql/schema/systable/helpers.h"
#include "villagesql/schema/victionary_client.h"
#include "villagesql/types/util.h"

namespace villagesql_unittest {

using namespace villagesql;

// A snapshot kept alive by a read guard on a thread of its own, from
// construction to destruction. A read guard on the test's own thread would
// not do: every guard the test takes while holding it would read the same
// snapshot. Read runs under the pinning guard and returns the snapshot.
class PinnedSnapshot {
 public:
  template <typename Read>
  PinnedSnapshot(villagesql::VictionaryClient &client, Read read)
      : m_thread([this, &client, read] {
          auto guard = client.get_read_guard();
          m_pinned.set_value(read());
          m_release.get_future().wait();
        }) {
    m_snapshot = m_pinned.get_future().get();
  }

  ~PinnedSnapshot() {
    m_release.set_value();
    m_thread.join();
  }

  PinnedSnapshot(const PinnedSnapshot &) = delete;
  PinnedSnapshot &operator=(const PinnedSnapshot &) = delete;

  const villagesql::VictionarySnapshot *get() const { return m_snapshot; }

 private:
  std::promise<const villagesql::VictionarySnapshot *> m_pinned;
  std::promise<void> m_release;
  const villagesql::VictionarySnapshot *m_snapshot{nullptr};
  // Last, so that the thread starts once the promises exist.
  std::thread m_thread;
};

class VictionaryClientTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // Each test gets the singleton instance
    client_ = &VictionaryClient::instance();

    // Initialize on first test only (singleton persists across tests)
    // Use init_for_testing() which skips database loading
    if (!client_->is_initialized()) {
      ASSERT_FALSE(client_->init_for_testing());
    }

    // Clear any existing data
    client_->clear_all_tables();

    // Set system character set
    system_charset_info = &my_charset_utf8mb3_general_ci;
  }

  void TearDown() override {
    // Clean up after each test
    client_->clear_all_tables();
  }

  // Keeps the published snapshot alive, for as long as the returned object
  // lives, so that a test can compare it with later ones. Note that a kept
  // snapshot adds to the use count of its entries.
  // m_published is private: friendship covers this fixture but not the
  // TEST_F classes derived from it, so the tests call this.
  std::unique_ptr<PinnedSnapshot> pin_snapshot() {
    return std::make_unique<PinnedSnapshot>(
        *client_, [this] { return client_->m_published.load(); });
  }

  // The number of replaced snapshots that are still kept, as found: nothing
  // is freed before they are counted.
  size_t retired_snapshot_count() {
    client_->lock_writer();
    const size_t count = client_->m_retired.size();
    client_->unlock_writer();
    return count;
  }

  // Same, for a test that holds a write guard.
  size_t retired_snapshot_count_under_write_guard() {
    return client_->m_retired.size();
  }

  VictionaryClient *client_;
};

// Test client initialization behavior
TEST_F(VictionaryClientTest, InitializationBehavior) {
  // Client should already be initialized from SetUp
  EXPECT_TRUE(client_->is_initialized());

  // Verify singleton returns the same instance
  EXPECT_EQ(client_, &VictionaryClient::instance());
}

// Test PropertyEntry structure
TEST_F(VictionaryClientTest, PropertyEntryBasics) {
  PropertyEntry entry(PropertyKey("version"));
  entry.value = "1";
  entry.description = "VillageSQL system schema version";

  EXPECT_EQ(entry.name(), "version");
  EXPECT_EQ(entry.value, "1");
  EXPECT_EQ(entry.description, "VillageSQL system schema version");
}

// Test SystemTableMap operations without initialization
TEST_F(VictionaryClientTest, OperationsWithoutInit) {
  // Operations should handle uninitialized state gracefully
  {
    auto guard = client_->get_read_guard();
    const PropertyEntry *entry = guard.properties().get_committed("version");
    EXPECT_EQ(entry, nullptr);
  }

  // Clear should be safe
  client_->clear_all_tables();
}

// Test SystemTableMap basic structure
TEST_F(VictionaryClientTest, SystemTableMapStructure) {
  auto guard = client_->get_read_guard();

  // Initially, map should be empty
  const PropertyEntry *entry = guard.properties().get_committed("version");
  EXPECT_EQ(entry, nullptr);

  auto stats = guard.properties().get_stats();
  EXPECT_EQ(stats.committed_entries, 0);
}

// Test clear operation
TEST_F(VictionaryClientTest, ClearAllTables) {
  // Clear should reset all tables
  client_->clear_all_tables();

  auto guard = client_->get_read_guard();
  auto stats = guard.properties().get_stats();

  EXPECT_EQ(stats.committed_entries, 0);
}

// Test get_prefix_committed for columns (which uses db.table prefix)
TEST_F(VictionaryClientTest, GetPrefixEntries) {
  auto guard = client_->get_read_guard();

  // Columns support prefix queries via ColumnKeyPrefix
  auto entries =
      guard.columns().get_prefix_committed(ColumnKeyPrefix("testdb", "t1"));
  EXPECT_TRUE(entries.empty());  // No entries added yet
}

// Test has_prefix_committed for columns
TEST_F(VictionaryClientTest, HasPrefixEntries) {
  auto guard = client_->get_read_guard();

  // Columns support prefix queries via ColumnKeyPrefix
  EXPECT_FALSE(
      guard.columns().has_prefix_committed(ColumnKeyPrefix("testdb", "t1")));
}

// Test transaction operations with null THD
TEST_F(VictionaryClientTest, TransactionOperationsWithNullTHD) {
  // These should handle null THD gracefully
  client_->commit_all_tables(nullptr);
  client_->rollback_all_tables(nullptr);
  EXPECT_FALSE(client_->write_all_uncommitted_entries(nullptr));
}

// Test thread safety with multiple operations
// This is a basic test - real thread safety testing would require
// spawning actual threads
TEST_F(VictionaryClientTest, ThreadSafetyBasic) {
  // Multiple operations should not crash
  for (int i = 0; i < 100; ++i) {
    {
      auto guard = client_->get_read_guard();
      guard.properties().get_committed("version");
      // Test prefix queries on columns (properties don't support prefix
      // queries)
      guard.columns().get_prefix_committed(ColumnKeyPrefix("testdb", "t1"));
      guard.columns().has_prefix_committed(ColumnKeyPrefix("testdb", "t1"));
    }

    if (i % 10 == 0) {
      client_->clear_all_tables();
    }
  }

  // Client should still be functional
  auto guard = client_->get_read_guard();
  auto stats = guard.properties().get_stats();

  EXPECT_EQ(stats.committed_entries, 0);
}

// Test commit/rollback of a session that has marked nothing
TEST_F(VictionaryClientTest, CommitRollbackWithNothingPending) {
  villagesql::VictionarySession session;

  // Commit and rollback should be safe even with no entries
  client_->commit_all_tables(session);
  client_->rollback_all_tables(session);
}

// Test RAII read guard
TEST_F(VictionaryClientTest, ReadGuard) {
  {
    auto guard = client_->get_read_guard();

    // The guard keeps its snapshot alive, we can safely access data
    const PropertyEntry *entry = guard.properties().get_committed("version");
    EXPECT_EQ(entry, nullptr);  // No entries in empty map

    // The read ends when the guard goes out of scope
  }

  // We can read again
  {
    auto guard = client_->get_read_guard();
    auto stats = guard.properties().get_stats();
    EXPECT_EQ(stats.committed_entries, 0);
  }
}

// Test RAII write guard
TEST_F(VictionaryClientTest, WriteGuard) {
  PropertyEntry entry(PropertyKey("test_key"));
  entry.value = "test_value";
  entry.description = "Test entry";

  villagesql::VictionarySession session;

  {
    auto guard = client_->get_write_guard();

    // We can mark entries for insertion
    bool error = guard.properties().MarkForInsertion(session, std::move(entry));
    EXPECT_FALSE(error);  // Should succeed

    // The writer mutex is released when the guard goes out of scope
  }

  // Clean up the uncommitted entry
  client_->rollback_all_tables(session);
}

// Test that guards work correctly with early returns
TEST_F(VictionaryClientTest, GuardEarlyReturn) {
  auto test_function = [this]() -> bool {
    auto guard = client_->get_read_guard();

    // Simulate early return (e.g., error condition)
    const PropertyEntry *entry = guard.properties().get_committed("missing");
    if (!entry) {
      return false;  // The read should still end
    }

    return true;
  };

  // Call function multiple times to ensure each read ends
  for (int i = 0; i < 10; ++i) {
    EXPECT_FALSE(test_function());
  }

  // Should still be able to read after all those early returns
  auto guard = client_->get_read_guard();
  auto stats = guard.properties().get_stats();
  EXPECT_EQ(stats.committed_entries, 0);
}

// ===== Key Normalization Tests =====

// Test key normalization with lower_case_table_names = 0 (case-sensitive)
TEST_F(VictionaryClientTest, KeyNormalizationCaseSensitive) {
  int original_setting = lower_case_table_names;
  lower_case_table_names = 0;  // Case-sensitive

  ColumnEntry entry1(ColumnKey("MyDB", "MyTable", "MyColumn"));
  ColumnEntry entry2(ColumnKey("mydb", "mytable", "mycolumn"));

  std::string key1 = entry1.key().str();
  std::string key2 = entry2.key().str();

  // With lower_case_table_names=0: DB and table names preserve case
  EXPECT_EQ(key1, "MyDB.MyTable.mycolumn");  // Column always lowercase
  EXPECT_EQ(key2, "mydb.mytable.mycolumn");

  // Keys should be DIFFERENT (case-sensitive)
  EXPECT_NE(key1, key2);

  // But extension/type names should still be case-insensitive
  TypeDescriptor type1(TypeDescriptorKey("COMPLEX", "MyExt", "1.0"));
  TypeDescriptor type2(TypeDescriptorKey("complex", "myext", "1.0"));
  EXPECT_EQ(type1.key().str(), type2.key().str());

  lower_case_table_names = original_setting;
}

// Test key normalization with lower_case_table_names = 1 (lowercase storage)
TEST_F(VictionaryClientTest, KeyNormalizationLowercaseStorage) {
  int original_setting = lower_case_table_names;
  lower_case_table_names = 1;  // Lowercase storage

  ColumnEntry entry1(ColumnKey("MyDB", "MyTable", "MyColumn"));
  ColumnEntry entry2(ColumnKey("MYDB", "MYTABLE", "MYCOLUMN"));
  ColumnEntry entry3(ColumnKey("mydb", "mytable", "mycolumn"));

  std::string key1 = entry1.key().str();
  std::string key2 = entry2.key().str();
  std::string key3 = entry3.key().str();

  // With lower_case_table_names=1: All names normalized to lowercase
  EXPECT_EQ(key1, "mydb.mytable.mycolumn");
  EXPECT_EQ(key2, "mydb.mytable.mycolumn");
  EXPECT_EQ(key3, "mydb.mytable.mycolumn");

  // All keys should be identical (case-insensitive)
  EXPECT_EQ(key1, key2);
  EXPECT_EQ(key2, key3);

  lower_case_table_names = original_setting;
}

// Test key normalization with lower_case_table_names = 2 (case-preserving,
// compare lowercase)
TEST_F(VictionaryClientTest, KeyNormalizationCasePreserving) {
  int original_setting = lower_case_table_names;
  lower_case_table_names = 2;  // Case-preserving but lowercase comparison

  ColumnEntry entry1(ColumnKey("MyDB", "MyTable", "MyColumn"));
  ColumnEntry entry2(ColumnKey("MYDB", "MYTABLE", "MYCOLUMN"));
  ColumnEntry entry3(ColumnKey("mydb", "mytable", "mycolumn"));

  std::string key1 = entry1.key().str();
  std::string key2 = entry2.key().str();
  std::string key3 = entry3.key().str();

  // With lower_case_table_names=2: Names normalized to lowercase for comparison
  EXPECT_EQ(key1, "mydb.mytable.mycolumn");
  EXPECT_EQ(key2, "mydb.mytable.mycolumn");
  EXPECT_EQ(key3, "mydb.mytable.mycolumn");

  // All keys should be identical (normalized for comparison)
  EXPECT_EQ(key1, key2);
  EXPECT_EQ(key2, key3);

  lower_case_table_names = original_setting;
}

// Test key immutability - private key fields prevent corruption
TEST_F(VictionaryClientTest, KeyImmutability) {
  PropertyEntry entry(PropertyKey("test_prop"));
  auto original_key = entry.key().str();

  // Modify public fields (non-key fields)
  entry.value = "new_value";
  entry.description = "new_description";

  // Key should remain unchanged (name is private)
  EXPECT_EQ(entry.key().str(), original_key);

  // Test ColumnEntry immutability
  ColumnEntry col_entry(ColumnKey("db", "table", "column"));
  auto original_col_key = col_entry.key().str();

  // Modify public fields (non-key fields)
  col_entry.extension_name = "new_extension";
  col_entry.extension_version = "2.0";
  col_entry.type_name = "NEW_TYPE";

  // Key should remain unchanged (db/table/column names are private)
  EXPECT_EQ(col_entry.key().str(), original_col_key);
}

// Test KeyPrefix types
TEST_F(VictionaryClientTest, KeyPrefixTypes) {
  int original_setting = test_get_lower_case_table_names();
  test_set_lower_case_table_names(1);  // Use lowercase for consistent behavior

  // Test ColumnKeyPrefix
  {
    ColumnKeyPrefix prefix("MyDB", "MyTable");
    EXPECT_EQ(prefix.db(), "MyDB");
    EXPECT_EQ(prefix.table(), "MyTable");
    // Prefix string should be normalized and end with "."
    EXPECT_EQ(prefix.str(), "mydb.mytable.");
  }

  // Test TypeDescriptorKeyPrefix with type name only
  {
    TypeDescriptorKeyPrefix prefix("COMPLEX");
    EXPECT_EQ(prefix.type_name(), "COMPLEX");
    EXPECT_EQ(prefix.extension_name(), "");
    EXPECT_EQ(prefix.str(), "complex.");
  }

  // Test TypeDescriptorKeyPrefix with type name and extension name
  {
    TypeDescriptorKeyPrefix prefix("VECTOR", "MyExt");
    EXPECT_EQ(prefix.type_name(), "VECTOR");
    EXPECT_EQ(prefix.extension_name(), "MyExt");
    EXPECT_EQ(prefix.str(), "vector.myext.");
  }

  // Test that prefix matches keys correctly
  {
    ColumnKeyPrefix prefix("testdb", "testtable");
    ColumnKey key1("testdb", "testtable", "col1");
    ColumnKey key2("testdb", "testtable", "col2");
    ColumnKey key3("testdb", "other_table", "col1");

    // key1 and key2 should start with prefix, key3 should not
    EXPECT_EQ(key1.str().substr(0, prefix.str().length()), prefix.str());
    EXPECT_EQ(key2.str().substr(0, prefix.str().length()), prefix.str());
    EXPECT_NE(key3.str().substr(0, prefix.str().length()), prefix.str());
  }

  test_set_lower_case_table_names(original_setting);
}

// Test prefix queries work correctly with current normalization
TEST_F(VictionaryClientTest, PrefixQueriesBasic) {
  villagesql::VictionarySession session;

  {
    auto guard = client_->get_write_guard();

    // Add entries with consistent casing
    ColumnEntry entry1(ColumnKey("testdb", "testtable", "col1"));
    entry1.extension_name = "test_ext";
    entry1.extension_version = "1.0";
    entry1.type_name = "TEST_TYPE";

    ColumnEntry entry2(ColumnKey("testdb", "testtable", "col2"));
    entry2.extension_name = "test_ext";
    entry2.extension_version = "1.0";
    entry2.type_name = "TEST_TYPE";

    guard.columns().MarkForInsertion(session, std::move(entry1));
    guard.columns().MarkForInsertion(session, std::move(entry2));
  }

  // Commit the entries
  // Grabs its own lock
  client_->commit_all_tables(session);

  {
    // Prefix query should find both entries for the same table
    auto guard = client_->get_read_guard();
    auto results = guard.columns().get_prefix_committed(
        ColumnKeyPrefix("testdb", "testtable"));
    EXPECT_EQ(results.size(), 2);
  }

  // Clean up - grabs its own lock
  client_->clear_all_tables();
}

// ===== Phase 1: Operation Tracking Tests =====

// Test basic DELETE operation
TEST_F(VictionaryClientTest, DeleteOperation) {
  villagesql::VictionarySession session;

  // First, add a column to committed state
  ColumnKey key("db1", "table1", "col1");
  ColumnEntry entry(key);
  entry.extension_name = "test_ext";
  entry.extension_version = "1.0";
  entry.type_name = "COMPLEX";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session, std::move(entry));
  }
  client_->commit_all_tables(session);

  // Verify it exists
  {
    auto guard = client_->get_read_guard();
    EXPECT_NE(guard.columns().get_committed(key), nullptr);
  }

  // Now mark for deletion
  {
    auto guard = client_->get_write_guard();
    EXPECT_FALSE(guard.columns().MarkForDeletion(session, key));
  }

  // Commit the deletion
  client_->commit_all_tables(session);

  // Verify it's gone
  {
    auto guard = client_->get_read_guard();
    EXPECT_EQ(guard.columns().get_committed(key), nullptr);
  }
}

// Test UPDATE operation with column rename
TEST_F(VictionaryClientTest, UpdateOperationWithRename) {
  villagesql::VictionarySession session;

  // Add a column
  ColumnKey old_key("db1", "table1", "old_name");
  ColumnEntry old_entry(old_key);
  old_entry.extension_name = "test_ext";
  old_entry.extension_version = "1.0";
  old_entry.type_name = "COMPLEX";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session, std::move(old_entry));
  }
  client_->commit_all_tables(session);

  // Mark for update (rename)
  ColumnKey new_key("db1", "table1", "new_name");
  ColumnEntry new_entry(new_key);
  new_entry.extension_name = "test_ext";
  new_entry.extension_version = "1.0";
  new_entry.type_name = "COMPLEX";

  {
    auto guard = client_->get_write_guard();
    EXPECT_FALSE(
        guard.columns().MarkForUpdate(session, std::move(new_entry), old_key));
  }

  // Commit the update
  client_->commit_all_tables(session);

  // Verify old key is gone, new key exists
  {
    auto guard = client_->get_read_guard();
    EXPECT_EQ(guard.columns().get_committed(old_key), nullptr);
    EXPECT_NE(guard.columns().get_committed(new_key), nullptr);
  }
}

// Mixed-case names round-trip through insert, update, and delete at
// lower_case_table_names=2: lookups are case-insensitive, components keep
// their as-entered case.
TEST_F(VictionaryClientTest, MixedCaseRoundTripCasePreserving) {
  int original_setting = test_get_lower_case_table_names();
  test_set_lower_case_table_names(2);

  villagesql::VictionarySession session;

  ColumnEntry entry(ColumnKey("MyDB", "MyTable", "MyColumn"));
  entry.extension_name = "test_ext";
  entry.extension_version = "1.0";
  entry.type_name = "COMPLEX";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session, std::move(entry));
  }
  client_->commit_all_tables(session);

  {
    auto guard = client_->get_read_guard();
    const ColumnEntry *found =
        guard.columns().get_committed(ColumnKey("MYDB", "mytable", "MyCoLuMn"));
    ASSERT_NE(found, nullptr);
    EXPECT_EQ(found->db_name(), "MyDB");
    EXPECT_EQ(found->table_name(), "MyTable");
    EXPECT_EQ(found->column_name(), "MyColumn");
  }

  // Rename via an old key spelled with different case.
  ColumnEntry renamed(ColumnKey("MyDB", "MyTable", "NewColumn"));
  renamed.extension_name = "test_ext";
  renamed.extension_version = "1.0";
  renamed.type_name = "COMPLEX";
  {
    auto guard = client_->get_write_guard();
    EXPECT_FALSE(guard.columns().MarkForUpdate(
        session, std::move(renamed), ColumnKey("mydb", "MYTABLE", "mycolumn")));
  }
  client_->commit_all_tables(session);

  {
    auto guard = client_->get_read_guard();
    EXPECT_EQ(
        guard.columns().get_committed(ColumnKey("MyDB", "MyTable", "MyColumn")),
        nullptr);
    const ColumnEntry *found = guard.columns().get_committed(
        ColumnKey("mydb", "mytable", "newcolumn"));
    ASSERT_NE(found, nullptr);
    EXPECT_EQ(found->column_name(), "NewColumn");
  }

  // Delete via a key spelled with different case.
  {
    auto guard = client_->get_write_guard();
    EXPECT_FALSE(guard.columns().MarkForDeletion(
        session, ColumnKey("MYDB", "MYTABLE", "NEWCOLUMN")));
  }
  client_->commit_all_tables(session);

  {
    auto guard = client_->get_read_guard();
    EXPECT_EQ(guard.columns().get_committed(
                  ColumnKey("MyDB", "MyTable", "NewColumn")),
              nullptr);
  }

  test_set_lower_case_table_names(original_setting);
}

// At lower_case_table_names=0, database and table names are case-sensitive;
// column names stay case-insensitive.
TEST_F(VictionaryClientTest, MixedCaseRoundTripCaseSensitive) {
  int original_setting = test_get_lower_case_table_names();
  test_set_lower_case_table_names(0);

  villagesql::VictionarySession session;

  ColumnEntry entry(ColumnKey("MyDB", "MyTable", "MyColumn"));
  entry.extension_name = "test_ext";
  entry.extension_version = "1.0";
  entry.type_name = "COMPLEX";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session, std::move(entry));
  }
  client_->commit_all_tables(session);

  {
    auto guard = client_->get_read_guard();
    // Differently-cased db/table names do not match.
    EXPECT_EQ(
        guard.columns().get_committed(ColumnKey("mydb", "mytable", "MyColumn")),
        nullptr);
    // Column lookup stays case-insensitive.
    const ColumnEntry *found =
        guard.columns().get_committed(ColumnKey("MyDB", "MyTable", "MYCOLUMN"));
    ASSERT_NE(found, nullptr);
    EXPECT_EQ(found->column_name(), "MyColumn");
  }

  {
    auto guard = client_->get_write_guard();
    EXPECT_FALSE(guard.columns().MarkForDeletion(
        session, ColumnKey("MyDB", "MyTable", "mycolumn")));
  }
  client_->commit_all_tables(session);

  {
    auto guard = client_->get_read_guard();
    EXPECT_EQ(
        guard.columns().get_committed(ColumnKey("MyDB", "MyTable", "MyColumn")),
        nullptr);
  }

  test_set_lower_case_table_names(original_setting);
}

// Accented db/table names stay distinct from their unaccented forms through the
// map: lookups should be case insensitive but not strip accents.
TEST_F(VictionaryClientTest, AccentedNameRoundTrip) {
  int original_setting = test_get_lower_case_table_names();
  test_set_lower_case_table_names(2);

  villagesql::VictionarySession session;

  ColumnEntry entry(ColumnKey("db1", "table1", "caf\xC3\xA9"));  // café
  entry.extension_name = "test_ext";
  entry.extension_version = "1.0";
  entry.type_name = "COMPLEX";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session, std::move(entry));
  }
  client_->commit_all_tables(session);

  {
    auto guard = client_->get_read_guard();
    // A differently-cased accented lookup finds the entry.
    const ColumnEntry *found = guard.columns().get_committed(
        ColumnKey("db1", "table1", "CAF\xC3\x89"));  // CAFÉ
    ASSERT_NE(found, nullptr);
    EXPECT_EQ(found->column_name(), "caf\xC3\xA9");

    // The unaccented spelling is a different identifier.
    EXPECT_EQ(guard.columns().get_committed(ColumnKey("db1", "table1", "cafe")),
              nullptr);
  }

  // Delete via the differently-cased accented spelling.
  {
    auto guard = client_->get_write_guard();
    EXPECT_FALSE(guard.columns().MarkForDeletion(
        session, ColumnKey("db1", "table1", "CAF\xC3\x89")));
  }
  client_->commit_all_tables(session);

  {
    auto guard = client_->get_read_guard();
    EXPECT_EQ(guard.columns().get_committed(
                  ColumnKey("db1", "table1", "caf\xC3\xA9")),
              nullptr);
  }

  test_set_lower_case_table_names(original_setting);
}

// Test multiple operations on same key (DELETE then INSERT)
TEST_F(VictionaryClientTest, MultipleOperationsSameKey) {
  villagesql::VictionarySession session;

  // Add initial column
  ColumnKey key("db1", "table1", "col1");
  ColumnEntry entry1(key);
  entry1.extension_name = "ext1";
  entry1.extension_version = "1.0";
  entry1.type_name = "TYPE1";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session, std::move(entry1));
  }
  client_->commit_all_tables(session);

  // Now in same transaction: DELETE then INSERT with same key but different
  // type
  villagesql::VictionarySession session2;

  ColumnEntry entry2(key);
  entry2.extension_name = "ext2";
  entry2.extension_version = "2.0";
  entry2.type_name = "TYPE2";

  {
    auto guard = client_->get_write_guard();
    EXPECT_FALSE(guard.columns().MarkForDeletion(session2, key));
    guard.columns().MarkForInsertion(session2, std::move(entry2));
  }

  // Commit should apply DELETE first, then INSERT
  client_->commit_all_tables(session2);

  // Verify final state has the new entry
  {
    auto guard = client_->get_read_guard();
    const ColumnEntry *result = guard.columns().get_committed(key);
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->extension_name, "ext2");
    EXPECT_EQ(result->type_name, "TYPE2");
  }
}

// Test MarkTableForRename
TEST_F(VictionaryClientTest, MarkTableForRename) {
  villagesql::VictionarySession session;

  // Define keys and common metadata
  ColumnKey old_key1("db1", "old_table", "col1");
  ColumnKey old_key2("db1", "old_table", "col2");
  ColumnKey new_key1("db1", "new_table", "col1");
  ColumnKey new_key2("db1", "new_table", "col2");

  // Add multiple columns for a table
  ColumnEntry col1(old_key1);
  col1.extension_name = "ext1";
  col1.extension_version = "1.0";
  col1.type_name = "TYPE1";

  ColumnEntry col2(old_key2);
  col2.extension_name = "ext1";
  col2.extension_version = "1.0";
  col2.type_name = "TYPE2";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session, std::move(col1));
    guard.columns().MarkForInsertion(session, std::move(col2));
  }
  client_->commit_all_tables(session);

  // Rename the table - mark each column for update
  villagesql::VictionarySession session2;
  {
    auto guard = client_->get_write_guard();

    // Rename col1
    ColumnEntry new_col1(new_key1);
    new_col1.extension_name = "ext1";
    new_col1.extension_version = "1.0";
    new_col1.type_name = "TYPE1";
    EXPECT_FALSE(
        guard.columns().MarkForUpdate(session2, std::move(new_col1), old_key1));

    // Rename col2
    ColumnEntry new_col2(new_key2);
    new_col2.extension_name = "ext1";
    new_col2.extension_version = "1.0";
    new_col2.type_name = "TYPE2";
    EXPECT_FALSE(
        guard.columns().MarkForUpdate(session2, std::move(new_col2), old_key2));
  }

  // Commit the rename
  client_->commit_all_tables(session2);

  // Verify old entries are gone, new entries exist
  {
    auto guard = client_->get_read_guard();
    EXPECT_EQ(guard.columns().get_committed(old_key1), nullptr);
    EXPECT_EQ(guard.columns().get_committed(old_key2), nullptr);
    EXPECT_NE(guard.columns().get_committed(new_key1), nullptr);
    EXPECT_NE(guard.columns().get_committed(new_key2), nullptr);
  }
}

// Test GetCustomColumnsForTable
TEST_F(VictionaryClientTest, GetCustomColumnsForTable) {
  villagesql::VictionarySession session;

  // Add columns for multiple tables
  ColumnEntry t1c1(ColumnKey("db1", "table1", "col1"));
  t1c1.extension_name = "ext1";
  t1c1.extension_version = "1.0";
  t1c1.type_name = "TYPE1";

  ColumnEntry t1c2(ColumnKey("db1", "table1", "col2"));
  t1c2.extension_name = "ext1";
  t1c2.extension_version = "1.0";
  t1c2.type_name = "TYPE2";

  ColumnEntry t2c1(ColumnKey("db1", "table2", "col1"));
  t2c1.extension_name = "ext1";
  t2c1.extension_version = "1.0";
  t2c1.type_name = "TYPE1";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session, std::move(t1c1));
    guard.columns().MarkForInsertion(session, std::move(t1c2));
    guard.columns().MarkForInsertion(session, std::move(t2c1));
  }
  client_->commit_all_tables(session);

  // Get columns for table1
  {
    auto guard = client_->get_read_guard();
    auto columns = guard.GetCustomColumnsForTable("db1", "table1");
    EXPECT_EQ(columns.size(), 2);

    // Verify correct columns returned
    bool found_col1 = false, found_col2 = false;
    for (const ColumnEntry *col : columns) {
      if (col->column_name() == "col1") found_col1 = true;
      if (col->column_name() == "col2") found_col2 = true;
    }
    EXPECT_TRUE(found_col1);
    EXPECT_TRUE(found_col2);
  }

  // Get columns for table2
  {
    auto guard = client_->get_read_guard();
    auto columns = guard.GetCustomColumnsForTable("db1", "table2");
    EXPECT_EQ(columns.size(), 1);
    EXPECT_EQ(columns[0]->column_name(), "col1");
  }
}

// Test transaction rollback discards operations
TEST_F(VictionaryClientTest, TransactionRollback) {
  villagesql::VictionarySession session;

  // Add a column and commit it
  ColumnKey key("db1", "table1", "col1");
  ColumnEntry entry(key);
  entry.extension_name = "ext1";
  entry.extension_version = "1.0";
  entry.type_name = "TYPE1";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session, std::move(entry));
  }
  client_->commit_all_tables(session);

  // Start new transaction, mark for deletion
  villagesql::VictionarySession session2;
  {
    auto guard = client_->get_write_guard();
    EXPECT_FALSE(guard.columns().MarkForDeletion(session2, key));
  }

  // Rollback instead of commit
  client_->rollback_all_tables(session2);

  // Entry should still exist (deletion was rolled back)
  {
    auto guard = client_->get_read_guard();
    EXPECT_NE(guard.columns().get_committed(key), nullptr);
  }
}

// The victionary generation changes on every commit that applies staged
// operations and on clear_all_tables(), and not on a rollback, a commit with
// nothing staged, or reads. Per-routine caches of custom SP params depend on
// this.
TEST_F(VictionaryClientTest, GenerationChangesOnCommitAndClear) {
  villagesql::VictionarySession session;
  ColumnKey key("db1", "table1", "gen_col");

  const uint64_t g0 = villagesql::VictionaryGeneration();

  // Nothing staged: commit leaves the generation alone.
  client_->commit_all_tables(session);
  EXPECT_EQ(villagesql::VictionaryGeneration(), g0);

  // A staged insert that is rolled back: unchanged.
  {
    ColumnEntry entry(key);
    entry.extension_name = "ext1";
    entry.extension_version = "1.0";
    entry.type_name = "TYPE1";
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session, std::move(entry));
  }
  client_->rollback_all_tables(session);
  EXPECT_EQ(villagesql::VictionaryGeneration(), g0);

  // A committed insert: changed.
  {
    ColumnEntry entry(key);
    entry.extension_name = "ext1";
    entry.extension_version = "1.0";
    entry.type_name = "TYPE1";
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session, std::move(entry));
  }
  client_->commit_all_tables(session);
  const uint64_t g1 = villagesql::VictionaryGeneration();
  EXPECT_GT(g1, g0);

  // Reads: unchanged.
  {
    auto guard = client_->get_read_guard();
    EXPECT_NE(guard.columns().get_committed(key), nullptr);
  }
  EXPECT_EQ(villagesql::VictionaryGeneration(), g1);

  // A committed delete: changed.
  {
    auto guard = client_->get_write_guard();
    EXPECT_FALSE(guard.columns().MarkForDeletion(session, key));
  }
  client_->commit_all_tables(session);
  const uint64_t g2 = villagesql::VictionaryGeneration();
  EXPECT_GT(g2, g1);

  // clear_all_tables(): changed.
  client_->clear_all_tables();
  EXPECT_GT(villagesql::VictionaryGeneration(), g2);
}

// Test operation ordering with complex scenario
TEST_F(VictionaryClientTest, ComplexOperationOrdering) {
  villagesql::VictionarySession session;

  // Scenario: RENAME col1→col2, DROP col2 (original), ADD col1 (new)
  // This tests that operations are applied in the correct order

  // Define keys
  ColumnKey key1("db1", "table1", "col1");
  ColumnKey key2("db1", "table1", "col2");

  // Setup: col1 and col2 exist
  ColumnEntry col1(key1);
  col1.extension_name = "ext1";
  col1.extension_version = "1.0";
  col1.type_name = "TYPE1";

  ColumnEntry col2(key2);
  col2.extension_name = "ext1";
  col2.extension_version = "1.0";
  col2.type_name = "TYPE2";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session, std::move(col1));
    guard.columns().MarkForInsertion(session, std::move(col2));
  }
  client_->commit_all_tables(session);

  // Transaction: RENAME col1→col2, DELETE col2, INSERT col1
  villagesql::VictionarySession session2;

  // Operation 1: Rename col1 to col2 (overwrites old col2)
  ColumnEntry col1_renamed(key2);
  col1_renamed.extension_name = "ext1";
  col1_renamed.extension_version = "1.0";
  col1_renamed.type_name = "TYPE1";  // Keep TYPE1 from col1

  // Operation 3: Add new col1
  ColumnEntry new_col1(key1);
  new_col1.extension_name = "ext2";
  new_col1.extension_version = "2.0";
  new_col1.type_name = "TYPE3";

  {
    auto guard = client_->get_write_guard();
    EXPECT_FALSE(
        guard.columns().MarkForUpdate(session2, std::move(col1_renamed), key1));

    // Operation 2: Delete original col2
    EXPECT_FALSE(guard.columns().MarkForDeletion(session2, key2));

    // Operation 3: Insert new col1
    guard.columns().MarkForInsertion(session2, std::move(new_col1));
  }

  // Commit and verify final state
  client_->commit_all_tables(session2);

  {
    auto guard = client_->get_read_guard();
    // Should have: col1 (TYPE3) and col2 (TYPE1 from original col1)
    const ColumnEntry *final_col1 = guard.columns().get_committed(key1);
    const ColumnEntry *final_col2 = guard.columns().get_committed(key2);

    ASSERT_NE(final_col1, nullptr);
    EXPECT_EQ(final_col1->type_name, "TYPE3");

    // Note: final_col2 might be nullptr if the DELETE removed it after the
    // UPDATE. This tests the actual operation ordering behavior
    (void)final_col2;  // Suppress unused variable warning
  }
}

// Test ExtensionEntry operations (added in PR 129)
TEST_F(VictionaryClientTest, ExtensionEntry_BasicOperations) {
  villagesql::VictionarySession session;

  // Create test extensions
  ExtensionKey key1("myext");
  ExtensionKey key2("otherext");
  ExtensionEntry ext1(key1);
  ext1.extension_version = "1.0.0";
  ext1.veb_sha256 = "abc123";
  ExtensionEntry ext2(key2);
  ext2.extension_version = "2.0.0";
  ext2.veb_sha256 = "def456";

  {
    // Mark for insertion
    auto guard = client_->get_write_guard();
    guard.extensions().MarkForInsertion(session, std::move(ext1));
    guard.extensions().MarkForInsertion(session, std::move(ext2));
  }

  // Commit changes
  client_->commit_all_tables(session);

  {
    // Verify both extensions exist
    auto guard = client_->get_read_guard();
    const ExtensionEntry *retrieved1 =
        guard.extensions().get_committed(key1.str());
    ASSERT_NE(retrieved1, nullptr);
    EXPECT_EQ(retrieved1->extension_name(), "myext");
    EXPECT_EQ(retrieved1->extension_version, "1.0.0");

    const ExtensionEntry *retrieved2 =
        guard.extensions().get_committed(key2.str());
    ASSERT_NE(retrieved2, nullptr);
    EXPECT_EQ(retrieved2->extension_name(), "otherext");
    EXPECT_EQ(retrieved2->extension_version, "2.0.0");
  }

  client_->clear_all_tables();
}

// Test get_all_committed for extensions
TEST_F(VictionaryClientTest, ExtensionEntry_GetAllCommitted) {
  villagesql::VictionarySession session;

  // Add multiple extensions
  ExtensionEntry ext1(ExtensionKey("ext1"));
  ext1.extension_version = "1.0.0";
  ext1.veb_sha256 = "sha256_1";
  ExtensionEntry ext2(ExtensionKey("ext2"));
  ext2.extension_version = "2.0.0";
  ext2.veb_sha256 = "sha256_2";
  ExtensionEntry ext3(ExtensionKey("ext3"));
  ext3.extension_version = "3.0.0";
  ext3.veb_sha256 = "sha256_3";

  {
    auto guard = client_->get_write_guard();
    guard.extensions().MarkForInsertion(session, std::move(ext1));
    guard.extensions().MarkForInsertion(session, std::move(ext2));
    guard.extensions().MarkForInsertion(session, std::move(ext3));
  }

  client_->commit_all_tables(session);

  {
    // Get all committed extensions
    auto guard = client_->get_read_guard();
    std::vector<const ExtensionEntry *> all_extensions =
        guard.extensions().get_all_committed();

    EXPECT_EQ(all_extensions.size(), 3);

    // Verify all three are present (order may vary)
    std::set<std::string> extension_names;
    for (const ExtensionEntry *entry : all_extensions) {
      extension_names.insert(entry->extension_name());
    }

    EXPECT_TRUE(extension_names.count("ext1") > 0);
    EXPECT_TRUE(extension_names.count("ext2") > 0);
    EXPECT_TRUE(extension_names.count("ext3") > 0);
  }

  client_->clear_all_tables();
}

// ===== Tests for get() method with uncommitted operations =====

// Test get() with multiple interleaved keys in same transaction
// Validates that operations on different keys don't interfere with each other
// Tests scenarios: UPDATE, DELETE+INSERT (recreate), and DELETE
TEST_F(VictionaryClientTest, GetMultipleInterleavedKeys) {
  villagesql::VictionarySession session;

  // Define keys first for later reference
  ColumnKey key1("db1", "table1", "col1");
  ColumnKey key2("db1", "table1", "col2");
  ColumnKey key3("db1", "table1", "col3");
  ColumnKey key4("db1", "table1", "col4");

  // Create entries for four different columns
  ColumnEntry col1_v1(key1);
  col1_v1.extension_name = "ext1";
  col1_v1.extension_version = "1.0";
  col1_v1.type_name = "TYPE1";

  ColumnEntry col2_v1(key2);
  col2_v1.extension_name = "ext1";
  col2_v1.extension_version = "1.0";
  col2_v1.type_name = "TYPE2";

  ColumnEntry col3_v1(key3);
  col3_v1.extension_name = "ext1";
  col3_v1.extension_version = "1.0";
  col3_v1.type_name = "TYPE3";

  ColumnEntry col4_v1(key4);
  col4_v1.extension_name = "ext1";
  col4_v1.extension_version = "1.0";
  col4_v1.type_name = "TYPE4";

  // Updated versions
  ColumnEntry col1_v2(key1);
  col1_v2.extension_name = "ext2";
  col1_v2.extension_version = "2.0";
  col1_v2.type_name = "TYPE1_UPDATED";

  ColumnEntry col2_v2(key2);
  col2_v2.extension_name = "ext2";
  col2_v2.extension_version = "2.0";
  col2_v2.type_name = "TYPE2_UPDATED";

  // Recreated version of col3 (after delete)
  ColumnEntry col3_v2(key3);
  col3_v2.extension_name = "ext3";
  col3_v2.extension_version = "3.0";
  col3_v2.type_name = "TYPE3_RECREATED";

  {
    auto guard = client_->get_write_guard();

    // Interleave operations on different keys:
    // - col1: INSERT -> UPDATE (simple update)
    // - col2: INSERT -> UPDATE (simple update)
    // - col3: INSERT -> DELETE -> INSERT (delete and recreate)
    // - col4: INSERT -> DELETE (just delete)
    guard.columns().MarkForInsertion(session, std::move(col1_v1));
    guard.columns().MarkForInsertion(session, std::move(col2_v1));
    guard.columns().MarkForUpdate(session, std::move(col1_v2),
                                  key1);  // Update col1
    guard.columns().MarkForInsertion(session, std::move(col3_v1));
    guard.columns().MarkForUpdate(session, std::move(col2_v2),
                                  key2);  // Update col2
    guard.columns().MarkForInsertion(session, std::move(col4_v1));
    guard.columns().MarkForDeletion(session, key3);  // Delete col3
    guard.columns().MarkForInsertion(session,
                                     std::move(col3_v2));  // Recreate col3
    guard.columns().MarkForDeletion(session, key4);        // Delete col4

    // Verify each key returns its most recent version
    const ColumnEntry *result1 = guard.columns().get(session, key1.str());
    ASSERT_NE(result1, nullptr);
    EXPECT_EQ(result1->type_name, "TYPE1_UPDATED");
    EXPECT_EQ(result1->extension_name, "ext2");

    const ColumnEntry *result2 = guard.columns().get(session, key2.str());
    ASSERT_NE(result2, nullptr);
    EXPECT_EQ(result2->type_name, "TYPE2_UPDATED");
    EXPECT_EQ(result2->extension_name, "ext2");

    // col3 was deleted then recreated - should see recreated version
    const ColumnEntry *result3 = guard.columns().get(session, key3.str());
    ASSERT_NE(result3, nullptr);
    EXPECT_EQ(result3->type_name, "TYPE3_RECREATED");
    EXPECT_EQ(result3->extension_name, "ext3");

    // col4 was deleted - should return nullptr
    const ColumnEntry *result4 = guard.columns().get(session, key4.str());
    EXPECT_EQ(result4, nullptr);

    // Verify that committed state is still empty for all keys
    EXPECT_EQ(guard.columns().get_committed(key1.str()), nullptr);
    EXPECT_EQ(guard.columns().get_committed(key2.str()), nullptr);
    EXPECT_EQ(guard.columns().get_committed(key3.str()), nullptr);
    EXPECT_EQ(guard.columns().get_committed(key4.str()), nullptr);
  }

  // Commit and verify final state
  client_->commit_all_tables(session);

  {
    auto guard = client_->get_read_guard();

    // col1 should be updated
    const ColumnEntry *committed1 = guard.columns().get_committed(key1.str());
    ASSERT_NE(committed1, nullptr);
    EXPECT_EQ(committed1->type_name, "TYPE1_UPDATED");

    // col2 should be updated
    const ColumnEntry *committed2 = guard.columns().get_committed(key2.str());
    ASSERT_NE(committed2, nullptr);
    EXPECT_EQ(committed2->type_name, "TYPE2_UPDATED");

    // col3 should be recreated version
    const ColumnEntry *committed3 = guard.columns().get_committed(key3.str());
    ASSERT_NE(committed3, nullptr);
    EXPECT_EQ(committed3->type_name, "TYPE3_RECREATED");
    EXPECT_EQ(committed3->extension_name, "ext3");

    // col4 should be deleted
    const ColumnEntry *committed4 = guard.columns().get_committed(key4.str());
    EXPECT_EQ(committed4, nullptr);
  }

  client_->clear_all_tables();
}

// Test get() returns uncommitted INSERT before commit
TEST_F(VictionaryClientTest, GetUncommittedInsert) {
  villagesql::VictionarySession session;

  ColumnKey key("db1", "table1", "col1");
  ColumnEntry entry(key);
  entry.extension_name = "ext1";
  entry.extension_version = "1.0";
  entry.type_name = "TYPE1";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session, std::move(entry));

    // get() should return the uncommitted entry
    const ColumnEntry *result = guard.columns().get(session, key.str());
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->type_name, "TYPE1");

    // get_committed() should still return nullptr
    EXPECT_EQ(guard.columns().get_committed(key.str()), nullptr);
  }

  // After commit, both should return the entry
  client_->commit_all_tables(session);

  {
    auto guard = client_->get_read_guard();
    const ColumnEntry *result1 = guard.columns().get(session, key.str());
    const ColumnEntry *result2 = guard.columns().get_committed(key.str());

    ASSERT_NE(result1, nullptr);
    ASSERT_NE(result2, nullptr);
    EXPECT_EQ(result1->type_name, result2->type_name);
  }

  client_->clear_all_tables();
}

// Test get() returns nullptr for uncommitted DELETE
TEST_F(VictionaryClientTest, GetUncommittedDelete) {
  villagesql::VictionarySession session1;
  villagesql::VictionarySession session2;

  // First, insert and commit an entry
  ColumnKey key("db1", "table1", "col1");
  ColumnEntry entry(key);
  entry.extension_name = "ext1";
  entry.extension_version = "1.0";
  entry.type_name = "TYPE1";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session1, std::move(entry));
  }
  client_->commit_all_tables(session1);

  // Now mark for deletion in a new transaction
  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForDeletion(session2, key);

    // get() should return nullptr (deleted in this transaction)
    EXPECT_EQ(guard.columns().get(session2, key.str()), nullptr);

    // But get_committed() should still return the entry
    EXPECT_NE(guard.columns().get_committed(key.str()), nullptr);
  }

  // After commit, both should return nullptr
  client_->commit_all_tables(session2);

  {
    auto guard = client_->get_read_guard();
    EXPECT_EQ(guard.columns().get(session2, key.str()), nullptr);
    EXPECT_EQ(guard.columns().get_committed(key.str()), nullptr);
  }

  client_->clear_all_tables();
}

// Test get() returns updated entry for uncommitted UPDATE
TEST_F(VictionaryClientTest, GetUncommittedUpdate) {
  villagesql::VictionarySession session1;
  villagesql::VictionarySession session2;

  // Insert initial entry
  ColumnKey key("db1", "table1", "col1");
  ColumnEntry entry(key);
  entry.extension_name = "ext1";
  entry.extension_version = "1.0";
  entry.type_name = "TYPE1";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session1, std::move(entry));
  }
  client_->commit_all_tables(session1);

  // Update the entry (change type)
  ColumnEntry updated_entry(key);
  updated_entry.extension_name = "ext2";
  updated_entry.extension_version = "2.0";
  updated_entry.type_name = "TYPE2";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForUpdate(session2, std::move(updated_entry), key);

    // get() should return the updated entry
    const ColumnEntry *result = guard.columns().get(session2, key.str());
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->type_name, "TYPE2");
    EXPECT_EQ(result->extension_name, "ext2");

    // get_committed() should still return the old entry
    const ColumnEntry *committed = guard.columns().get_committed(key.str());
    ASSERT_NE(committed, nullptr);
    EXPECT_EQ(committed->type_name, "TYPE1");
  }

  client_->clear_all_tables();
}

// Test get() with UPDATE that changes the key (rename)
TEST_F(VictionaryClientTest, GetUncommittedUpdateWithKeyChange) {
  villagesql::VictionarySession session1;
  villagesql::VictionarySession session2;

  // Insert initial entry
  ColumnKey old_key("db1", "table1", "old_col");
  ColumnKey new_key("db1", "table1", "new_col");
  ColumnEntry old_entry(old_key);
  old_entry.extension_name = "ext1";
  old_entry.extension_version = "1.0";
  old_entry.type_name = "TYPE1";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session1, std::move(old_entry));
  }
  client_->commit_all_tables(session1);

  // Rename the column
  ColumnEntry new_entry(new_key);
  new_entry.extension_name = "ext1";
  new_entry.extension_version = "1.0";
  new_entry.type_name = "TYPE1";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForUpdate(session2, std::move(new_entry), old_key);

    // get() with old key should return the renamed entry
    const ColumnEntry *result_old =
        guard.columns().get(session2, old_key.str());
    ASSERT_NE(result_old, nullptr);
    EXPECT_EQ(result_old->column_name(), "new_col");

    // get() with new key should also return the entry
    const ColumnEntry *result_new =
        guard.columns().get(session2, new_key.str());
    ASSERT_NE(result_new, nullptr);
    EXPECT_EQ(result_new->column_name(), "new_col");

    // get_committed() with old key should still return old entry
    const ColumnEntry *committed_old =
        guard.columns().get_committed(old_key.str());
    ASSERT_NE(committed_old, nullptr);
    EXPECT_EQ(committed_old->column_name(), "old_col");

    // get_committed() with new key should return nullptr
    EXPECT_EQ(guard.columns().get_committed(new_key.str()), nullptr);
  }

  client_->clear_all_tables();
}

// Test get() returns most recent operation when multiple operations on same key
TEST_F(VictionaryClientTest, GetMultipleUncommittedOperations) {
  villagesql::VictionarySession session;

  ColumnKey key("db1", "table1", "col1");
  ColumnEntry entry1(key);
  entry1.extension_name = "ext1";
  entry1.extension_version = "1.0";
  entry1.type_name = "TYPE1";

  ColumnEntry entry2(key);
  entry2.extension_name = "ext2";
  entry2.extension_version = "2.0";
  entry2.type_name = "TYPE2";

  ColumnEntry entry3(key);
  entry3.extension_name = "ext3";
  entry3.extension_version = "3.0";
  entry3.type_name = "TYPE3";

  {
    auto guard = client_->get_write_guard();

    // INSERT, then UPDATE, then UPDATE again
    guard.columns().MarkForInsertion(session, std::move(entry1));
    guard.columns().MarkForUpdate(session, std::move(entry2), key);
    guard.columns().MarkForUpdate(session, std::move(entry3), key);

    // get() should return the most recent (entry3)
    const ColumnEntry *result = guard.columns().get(session, key.str());
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->type_name, "TYPE3");
    EXPECT_EQ(result->extension_name, "ext3");
  }

  client_->clear_all_tables();
}

// Test get() returns nullptr after DELETE even if there were prior operations
TEST_F(VictionaryClientTest, GetDeleteAfterMultipleOperations) {
  villagesql::VictionarySession session;

  ColumnKey key("db1", "table1", "col1");
  ColumnEntry entry1(key);
  entry1.extension_name = "ext1";
  entry1.extension_version = "1.0";
  entry1.type_name = "TYPE1";

  ColumnEntry entry2(key);
  entry2.extension_name = "ext2";
  entry2.extension_version = "2.0";
  entry2.type_name = "TYPE2";

  {
    auto guard = client_->get_write_guard();

    // INSERT, UPDATE, then DELETE
    guard.columns().MarkForInsertion(session, std::move(entry1));
    guard.columns().MarkForUpdate(session, std::move(entry2), key);
    guard.columns().MarkForDeletion(session, key);

    // get() should return nullptr (most recent operation is DELETE)
    EXPECT_EQ(guard.columns().get(session, key.str()), nullptr);
  }

  client_->clear_all_tables();
}

// Test get() with nullptr THD falls back to get_committed()
TEST_F(VictionaryClientTest, GetWithNullTHD) {
  villagesql::VictionarySession session;

  ColumnKey key("db1", "table1", "col1");
  ColumnEntry entry(key);
  entry.extension_name = "ext1";
  entry.extension_version = "1.0";
  entry.type_name = "TYPE1";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session, std::move(entry));
  }
  client_->commit_all_tables(session);

  {
    auto guard = client_->get_read_guard();

    // get() with nullptr THD should behave like get_committed()
    const ColumnEntry *result1 = guard.columns().get(nullptr, key.str());
    const ColumnEntry *result2 = guard.columns().get_committed(key.str());

    ASSERT_NE(result1, nullptr);
    ASSERT_NE(result2, nullptr);
    EXPECT_EQ(result1->type_name, result2->type_name);
  }

  client_->clear_all_tables();
}

// Test get() from different session doesn't see uncommitted operations
TEST_F(VictionaryClientTest, GetFromDifferentSession) {
  villagesql::VictionarySession session1;
  villagesql::VictionarySession session2;

  ColumnKey key("db1", "table1", "col1");
  ColumnEntry entry(key);
  entry.extension_name = "ext1";
  entry.extension_version = "1.0";
  entry.type_name = "TYPE1";

  {
    auto guard = client_->get_write_guard();

    // session1 marks for insertion
    guard.columns().MarkForInsertion(session1, std::move(entry));

    // session1 should see the uncommitted entry
    const ColumnEntry *result1 = guard.columns().get(session1, key.str());
    ASSERT_NE(result1, nullptr);
    EXPECT_EQ(result1->type_name, "TYPE1");

    // session2 should NOT see it (different transaction)
    const ColumnEntry *result2 = guard.columns().get(session2, key.str());
    EXPECT_EQ(result2, nullptr);
  }

  client_->clear_all_tables();
}

// Test get() after rollback returns committed state
TEST_F(VictionaryClientTest, GetAfterRollback) {
  villagesql::VictionarySession session1;
  villagesql::VictionarySession session2;

  // Commit an entry
  ColumnKey key("db1", "table1", "col1");
  ColumnEntry entry1(key);
  entry1.extension_name = "ext1";
  entry1.extension_version = "1.0";
  entry1.type_name = "TYPE1";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session1, std::move(entry1));
  }
  client_->commit_all_tables(session1);

  // Start new transaction and update
  ColumnEntry entry2(key);
  entry2.extension_name = "ext2";
  entry2.extension_version = "2.0";
  entry2.type_name = "TYPE2";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForUpdate(session2, std::move(entry2), key);

    // Before rollback, get() sees updated entry
    const ColumnEntry *result = guard.columns().get(session2, key.str());
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->type_name, "TYPE2");
  }

  // Rollback the update
  client_->rollback_all_tables(session2);

  {
    auto guard = client_->get_read_guard();

    // After rollback, get() should see original committed entry
    const ColumnEntry *result = guard.columns().get(session2, key.str());
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->type_name, "TYPE1");
  }

  client_->clear_all_tables();
}

// Test read_string_field clears output when field is NULL
TEST_F(VictionaryClientTest, ReadStringFieldClearsOnNull) {
  TABLE_SHARE share;

  // Create a nullable varchar field
  Mock_field_varstring field(&share, "test_field", 100, true /* is_nullable */);

  // Pre-populate the output string with a value
  std::string out = "previous_value";
  EXPECT_EQ(out, "previous_value");

  // Set the field to NULL
  field.set_null();
  EXPECT_TRUE(field.is_null());

  // Read from the null field - should clear the output
  read_string_field(&field, out);

  // The output should be empty (cleared) when field is NULL
  EXPECT_EQ(out, "");
}

// ===== Tests for PersistenceMode::MEMORY_ONLY =====

// Test fixture for MEMORY_ONLY SystemTableMap tests
class MemoryOnlySystemTableMapTest : public ::testing::Test {};

// Test that MEMORY_ONLY maps have the correct persistence_mode constant
TEST_F(MemoryOnlySystemTableMapTest, PersistenceModeConstant) {
  villagesql::SystemTableMap<villagesql::TypeDescriptor,
                             villagesql::PersistenceMode::MEMORY_ONLY>
      memory_only_map;

  EXPECT_EQ(memory_only_map.persistence_mode,
            villagesql::PersistenceMode::MEMORY_ONLY);
}

// Test that MEMORY_ONLY maps support basic insert/commit operations
TEST_F(MemoryOnlySystemTableMapTest, InsertAndCommit) {
  villagesql::SystemTableMap<villagesql::TypeDescriptor,
                             villagesql::PersistenceMode::MEMORY_ONLY>
      map;
  villagesql::VictionarySession session;

  villagesql::TypeDescriptorKey key("MYTYPE", "myext", "1.0");
  villagesql::TypeDescriptor entry(key);

  {
    // Mark for insertion
    EXPECT_FALSE(map.MarkForInsertion(session, std::move(entry)));

    // Should be visible via get() but not get_committed()
    const villagesql::TypeDescriptor *uncommitted = map.get(session, key.str());
    ASSERT_NE(uncommitted, nullptr);
    EXPECT_EQ(uncommitted->type_name(), "MYTYPE");

    const villagesql::TypeDescriptor *committed = map.get_committed(key.str());
    EXPECT_EQ(committed, nullptr);

    // Commit
    map.commit(session);

    // Now should be visible via both
    const villagesql::TypeDescriptor *after_commit =
        map.get_committed(key.str());
    ASSERT_NE(after_commit, nullptr);
    EXPECT_EQ(after_commit->type_name(), "MYTYPE");
  }
}

// Test that MEMORY_ONLY maps support rollback
TEST_F(MemoryOnlySystemTableMapTest, InsertAndRollback) {
  villagesql::SystemTableMap<villagesql::TypeDescriptor,
                             villagesql::PersistenceMode::MEMORY_ONLY>
      map;
  villagesql::VictionarySession session;

  villagesql::TypeDescriptorKey key("ROLLBACK_TYPE", "ext", "1.0");
  villagesql::TypeDescriptor entry(key);

  {
    // Mark for insertion
    EXPECT_FALSE(map.MarkForInsertion(session, std::move(entry)));

    // Should be visible via get()
    const villagesql::TypeDescriptor *uncommitted = map.get(session, key.str());
    ASSERT_NE(uncommitted, nullptr);

    // Rollback
    map.rollback(session);

    // Should no longer be visible
    const villagesql::TypeDescriptor *after_rollback =
        map.get(session, key.str());
    EXPECT_EQ(after_rollback, nullptr);

    const villagesql::TypeDescriptor *committed = map.get_committed(key.str());
    EXPECT_EQ(committed, nullptr);
  }
}

// Test that MEMORY_ONLY maps support delete operations
TEST_F(MemoryOnlySystemTableMapTest, DeleteAndCommit) {
  villagesql::SystemTableMap<villagesql::TypeDescriptor,
                             villagesql::PersistenceMode::MEMORY_ONLY>
      map;
  villagesql::VictionarySession session;

  villagesql::TypeDescriptorKey key("DELETE_TYPE", "ext", "1.0");
  villagesql::TypeDescriptor entry(key);

  {
    // Insert and commit
    map.MarkForInsertion(session, std::move(entry));
    map.commit(session);

    // Verify it exists
    ASSERT_NE(map.get_committed(key.str()), nullptr);

    // Mark for deletion
    map.MarkForDeletion(session, key);

    // get() should return nullptr (deleted in this txn)
    EXPECT_EQ(map.get(session, key.str()), nullptr);

    // get_committed() should still show it
    EXPECT_NE(map.get_committed(key.str()), nullptr);

    // Commit the deletion
    map.commit(session);

    // Now it should be gone from committed too
    EXPECT_EQ(map.get_committed(key.str()), nullptr);
  }
}

// Test transaction isolation between sessions for MEMORY_ONLY maps
TEST_F(MemoryOnlySystemTableMapTest, TransactionIsolation) {
  villagesql::SystemTableMap<villagesql::TypeDescriptor,
                             villagesql::PersistenceMode::MEMORY_ONLY>
      map;
  villagesql::VictionarySession session_A;
  villagesql::VictionarySession session_B;

  villagesql::TypeDescriptorKey key("ISOLATED_TYPE", "ext", "1.0");
  villagesql::TypeDescriptor entry(key);

  {
    // Session A inserts
    map.MarkForInsertion(session_A, std::move(entry));

    // Session A can see it
    EXPECT_NE(map.get(session_A, key.str()), nullptr);

    // Session B cannot see it (different transaction)
    EXPECT_EQ(map.get(session_B, key.str()), nullptr);

    // Commit from session A
    map.commit(session_A);

    // Now session B can see it (committed)
    EXPECT_NE(map.get(session_B, key.str()), nullptr);
  }
}

// Note: reload_from_table and write_uncommitted_to_table do not exist for
// MEMORY_ONLY maps (SFINAE removes them). Attempting to call them would be a
// compile error, which is the intended behavior - there's no backing table.

// ===== Tests for TypeDescriptor in VictionaryClient =====

// Dummy function pointers for TypeDescriptor tests
static bool test_encode(unsigned char *, size_t, const char *, size_t,
                        size_t *) {
  return false;
}
static bool test_decode(const unsigned char *, size_t, char *, size_t,
                        size_t *) {
  return false;
}
static int test_compare(const unsigned char *, size_t, const unsigned char *,
                        size_t) {
  return 0;
}

// Test TypeDescriptor operations through VictionaryClient
TEST_F(VictionaryClientTest, TypeDescriptorOperations) {
  villagesql::VictionarySession session;

  // Create a TypeDescriptor
  villagesql::TypeDescriptor desc(
      villagesql::TypeDescriptorKey("COMPLEX", "test_ext", "1.0.0"),
      VEF_PROTOCOL_1, /*extension_protocol=*/VEF_PROTOCOL_1,
      1,                  // implementation_type
      16,                 // persisted_length
      256,                // max_decode_buffer_length
      0,                  // max_persisted_length
      LengthKind::Fixed,  // length_kind
      villagesql::EncodeFunction(test_encode),
      villagesql::DecodeFunction(test_decode),
      villagesql::CompareFunction(test_compare));

  {
    auto guard = client_->get_write_guard();

    // Mark for insertion
    EXPECT_FALSE(
        guard.type_descriptors().MarkForInsertion(session, std::move(desc)));

    // Create another descriptor to look up the key
    villagesql::TypeDescriptorKey key("COMPLEX", "test_ext", "1.0.0");

    // Should be visible via get() but not get_committed()
    const villagesql::TypeDescriptor *uncommitted =
        guard.type_descriptors().get(session, key.str());
    ASSERT_NE(uncommitted, nullptr);
    EXPECT_EQ(uncommitted->type_name(), "COMPLEX");
    EXPECT_EQ(uncommitted->extension_name(), "test_ext");
    EXPECT_EQ(uncommitted->persisted_length(), 16);

    const villagesql::TypeDescriptor *committed =
        guard.type_descriptors().get_committed(key.str());
    EXPECT_EQ(committed, nullptr);
  }

  // Commit
  client_->commit_all_tables(session);

  {
    auto guard = client_->get_read_guard();

    villagesql::TypeDescriptorKey key("COMPLEX", "test_ext", "1.0.0");
    const villagesql::TypeDescriptor *committed =
        guard.type_descriptors().get_committed(key.str());
    ASSERT_NE(committed, nullptr);
    EXPECT_EQ(committed->type_name(), "COMPLEX");
    EXPECT_EQ(committed->extension_name(), "test_ext");
    EXPECT_EQ(committed->implementation_type(), 1);
    EXPECT_EQ(committed->persisted_length(), 16);
    EXPECT_EQ(committed->max_decode_buffer_length(), 256);
  }
}

// Test TypeDescriptor rollback through VictionaryClient
TEST_F(VictionaryClientTest, TypeDescriptorRollback) {
  villagesql::VictionarySession session;

  villagesql::TypeDescriptor desc(
      villagesql::TypeDescriptorKey("ROLLBACK_TYPE", "ext", "1.0"),
      VEF_PROTOCOL_1, /*extension_protocol=*/VEF_PROTOCOL_1, 0, 8, 64,
      0,                  // max_persisted_length
      LengthKind::Fixed,  // length_kind
      villagesql::EncodeFunction(test_encode),
      villagesql::DecodeFunction(test_decode),
      villagesql::CompareFunction(test_compare));

  {
    auto guard = client_->get_write_guard();
    guard.type_descriptors().MarkForInsertion(session, std::move(desc));

    // Verify it's visible
    villagesql::TypeDescriptorKey key("ROLLBACK_TYPE", "ext", "1.0");
    EXPECT_NE(guard.type_descriptors().get(session, key.str()), nullptr);
  }

  // Rollback instead of commit
  client_->rollback_all_tables(session);

  {
    auto guard = client_->get_read_guard();
    villagesql::TypeDescriptorKey key("ROLLBACK_TYPE", "ext", "1.0");
    EXPECT_EQ(guard.type_descriptors().get_committed(key.str()), nullptr);
  }
}

// ===== Tests for acquire() method with reference counting =====

// Test basic acquire functionality - returns valid pointer for existing entry
TEST_F(VictionaryClientTest, AcquireBasic) {
  villagesql::VictionarySession session;

  // Create and commit an entry
  ColumnKey key("testdb", "testtable", "col1");
  ColumnEntry entry(key);
  entry.extension_name = "test_ext";
  entry.type_name = "COMPLEX";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session, std::move(entry));
  }
  client_->commit_all_tables(session);

  // Create a MEM_ROOT for the test
  MEM_ROOT mem_root(PSI_NOT_INSTRUMENTED, 1024);

  {
    auto guard = client_->get_read_guard();

    // Acquire the entry
    const ColumnEntry *acquired = guard.columns().acquire(key.str(), mem_root);

    ASSERT_NE(acquired, nullptr);
    EXPECT_EQ(acquired->db_name(), "testdb");
    EXPECT_EQ(acquired->table_name(), "testtable");
    EXPECT_EQ(acquired->column_name(), "col1");
    EXPECT_EQ(acquired->extension_name, "test_ext");
  }

  // MEM_ROOT cleanup happens when mem_root goes out of scope
}

// Test acquire on non-existent key returns nullptr
TEST_F(VictionaryClientTest, AcquireNonExistent) {
  MEM_ROOT mem_root(PSI_NOT_INSTRUMENTED, 1024);

  {
    auto guard = client_->get_read_guard();

    const ColumnEntry *acquired =
        guard.columns().acquire("nonexistent.key.here", mem_root);

    EXPECT_EQ(acquired, nullptr);
  }
}

// Test that acquire keeps entry alive via reference counting
TEST_F(VictionaryClientTest, AcquireKeepsEntryAlive) {
  villagesql::VictionarySession session;

  // Create and commit a TypeDescriptor entry
  TypeDescriptorKey key("REFCOUNT_TYPE", "ext", "1.0");
  TypeDescriptor entry(key, VEF_PROTOCOL_1,
                       /*extension_protocol=*/VEF_PROTOCOL_1, 0, 42, 0,
                       0,                  // max_persisted_length
                       LengthKind::Fixed,  // length_kind
                       EncodeFunction(test_encode), DecodeFunction(test_decode),
                       CompareFunction(test_compare));

  {
    auto guard = client_->get_write_guard();
    guard.type_descriptors().MarkForInsertion(session, std::move(entry));
  }
  client_->commit_all_tables(session);

  // Create a MEM_ROOT that will outlive the lock scope
  MEM_ROOT mem_root(PSI_NOT_INSTRUMENTED, 1024);
  const TypeDescriptor *acquired = nullptr;

  {
    auto guard = client_->get_read_guard();

    // Before acquire, refcount should be 1 (only in the map)
    EXPECT_EQ(guard.type_descriptors().get_use_count(key.str()), 1);

    acquired = guard.type_descriptors().acquire(key.str(), mem_root);
    ASSERT_NE(acquired, nullptr);

    // After acquire, refcount should be 2 (map + cleanup callback copy)
    EXPECT_EQ(guard.type_descriptors().get_use_count(key.str()), 2);
  }
  // Lock is released here, but acquired pointer should still be valid
  // because the shared_ptr copy is keeping the entry alive

  // Access the entry outside the lock (safe because of refcount)
  EXPECT_EQ(acquired->type_name(), "REFCOUNT_TYPE");
  EXPECT_EQ(acquired->persisted_length(), 42);

  {
    auto guard = client_->get_read_guard();
    // Refcount should still be 2 before Clear
    EXPECT_EQ(guard.type_descriptors().get_use_count(key.str()), 2);
  }

  // Clear the MEM_ROOT - this triggers the cleanup callback
  mem_root.Clear();

  {
    auto guard = client_->get_read_guard();
    // After Clear(), refcount should be back to 1
    EXPECT_EQ(guard.type_descriptors().get_use_count(key.str()), 1);
  }
}

// Test acquire with key_type overload
TEST_F(VictionaryClientTest, AcquireWithKeyType) {
  villagesql::VictionarySession session;

  PropertyKey key("test_property");
  PropertyEntry entry(key);
  entry.value = "test_value";

  {
    auto guard = client_->get_write_guard();
    guard.properties().MarkForInsertion(session, std::move(entry));
  }
  client_->commit_all_tables(session);

  MEM_ROOT mem_root(PSI_NOT_INSTRUMENTED, 1024);

  {
    auto guard = client_->get_read_guard();

    // Use the key_type overload
    const PropertyEntry *acquired = guard.properties().acquire(key, mem_root);

    ASSERT_NE(acquired, nullptr);
    EXPECT_EQ(acquired->name(), "test_property");
    EXPECT_EQ(acquired->value, "test_value");
  }
}

// Test multiple acquires on the same entry
TEST_F(VictionaryClientTest, AcquireMultipleTimes) {
  villagesql::VictionarySession session;

  ColumnKey key("db", "table", "col");
  ColumnEntry entry(key);
  entry.type_name = "TYPE";

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session, std::move(entry));
  }
  client_->commit_all_tables(session);

  MEM_ROOT mem_root1(PSI_NOT_INSTRUMENTED, 1024);
  MEM_ROOT mem_root2(PSI_NOT_INSTRUMENTED, 1024);

  const ColumnEntry *acquired1 = nullptr;
  const ColumnEntry *acquired2 = nullptr;

  {
    auto guard = client_->get_read_guard();

    // Acquire twice with different MEM_ROOTs
    acquired1 = guard.columns().acquire(key.str(), mem_root1);
    acquired2 = guard.columns().acquire(key.str(), mem_root2);

    ASSERT_NE(acquired1, nullptr);
    ASSERT_NE(acquired2, nullptr);
    // Both should point to the same entry
    EXPECT_EQ(acquired1, acquired2);
  }

  // Clear one MEM_ROOT - the other should still keep entry alive
  mem_root1.Clear();

  // acquired2 should still be valid (mem_root2 still holds a reference)
  EXPECT_EQ(acquired2->column_name(), "col");

  // Clear the second MEM_ROOT
  mem_root2.Clear();
}

// Test acquire_or_create creates a new entry when not present
TEST_F(VictionaryClientTest, AcquireOrCreateNew) {
  villagesql::VictionarySession session;

  // Create a TypeDescriptor for the type
  TypeDescriptor type_desc(TypeDescriptorKey("AOTEST_TYPE", "test_ext", "1.0.0"));

  {
    auto guard = client_->get_write_guard();
    guard.type_descriptors().MarkForInsertion(session, std::move(type_desc));
  }
  client_->commit_all_tables(session);

  MEM_ROOT mem_root(PSI_NOT_INSTRUMENTED, 1024);

  // Create a TypeContextKey
  TypeContextKey ctx_key("AOTEST_TYPE", "test_ext", "1.0.0", TypeParameters());

  const TypeContext *ctx = nullptr;
  {
    auto guard = client_->get_read_guard();

    // Get the TypeDescriptor pointer
    const TypeDescriptor *desc_ptr =
        guard.type_descriptors().get_committed(ctx_key.descriptor_key());
    ASSERT_NE(desc_ptr, nullptr);

    // Verify entry doesn't exist yet
    EXPECT_EQ(guard.type_contexts().get_committed(ctx_key), nullptr);

    // acquire_or_create should create the entry
    ctx = guard.acquire_or_create_type_context(ctx_key, mem_root, desc_ptr);

    ASSERT_NE(ctx, nullptr);
    EXPECT_EQ(ctx->type_name(), "AOTEST_TYPE");
    EXPECT_EQ(ctx->extension_name(), "test_ext");
    EXPECT_EQ(ctx->extension_version(), "1.0.0");
    EXPECT_EQ(ctx->descriptor(), desc_ptr);

    // The guard goes on reading its own snapshot, from before the entry was
    // created.
    EXPECT_EQ(guard.type_contexts().get_committed(ctx_key), nullptr);
  }

  {
    // This guard reads the only snapshot alive, so the count is exact.
    auto guard = client_->get_write_guard_alone();

    // Entry should now exist in the map
    EXPECT_EQ(guard.type_contexts().get_committed(ctx_key), ctx);

    // Reference count should be 2 (map + our acquire)
    EXPECT_EQ(guard.type_contexts().get_use_count(ctx_key.str()), 2);
  }
}

// Test acquire_or_create returns existing entry when present
TEST_F(VictionaryClientTest, AcquireOrCreateExisting) {
  villagesql::VictionarySession session;

  // Create a TypeDescriptor for the type
  TypeDescriptor type_desc(TypeDescriptorKey("AOTEST_TYPE2", "test_ext", "1.0.0"));

  {
    auto guard = client_->get_write_guard();
    guard.type_descriptors().MarkForInsertion(session, std::move(type_desc));
  }
  client_->commit_all_tables(session);

  MEM_ROOT mem_root1(PSI_NOT_INSTRUMENTED, 1024);
  MEM_ROOT mem_root2(PSI_NOT_INSTRUMENTED, 1024);
  MEM_ROOT mem_root3(PSI_NOT_INSTRUMENTED, 1024);

  TypeContextKey ctx_key("AOTEST_TYPE2", "test_ext", "1.0.0", TypeParameters());

  const TypeContext *ctx1 = nullptr;
  const TypeContext *ctx2 = nullptr;
  const TypeContext *ctx3 = nullptr;

  {
    auto guard = client_->get_read_guard();

    const TypeDescriptor *desc_ptr =
        guard.type_descriptors().get_committed(ctx_key.descriptor_key());
    ASSERT_NE(desc_ptr, nullptr);

    // First call creates the entry
    ctx1 = guard.acquire_or_create_type_context(ctx_key, mem_root1, desc_ptr);
    ASSERT_NE(ctx1, nullptr);

    // Second call through the same guard, whose snapshot does not have the
    // entry: the writer path finds it in the current snapshot.
    ctx2 = guard.acquire_or_create_type_context(ctx_key, mem_root2, desc_ptr);
    ASSERT_NE(ctx2, nullptr);

    // Both pointers should be the same
    EXPECT_EQ(ctx1, ctx2);
  }

  {
    auto guard = client_->get_read_guard();

    const TypeDescriptor *desc_ptr =
        guard.type_descriptors().get_committed(ctx_key.descriptor_key());
    ASSERT_NE(desc_ptr, nullptr);

    // A call through a new guard finds the entry in its snapshot
    ctx3 = guard.acquire_or_create_type_context(ctx_key, mem_root3, desc_ptr);
    EXPECT_EQ(ctx1, ctx3);
  }

  // The use counts below are read through get_write_guard_alone(): such a
  // guard reads the only snapshot alive, so the count is exact.
  {
    auto guard = client_->get_write_guard_alone();
    // Refcount should be 4 (map + three acquires)
    EXPECT_EQ(guard.type_contexts().get_use_count(ctx_key.str()), 4);
  }

  // Clear first MEM_ROOT
  mem_root1.Clear();

  {
    auto guard = client_->get_write_guard_alone();
    // Refcount should be 3 now
    EXPECT_EQ(guard.type_contexts().get_use_count(ctx_key.str()), 3);
  }

  // Clear the other MEM_ROOTs
  mem_root2.Clear();
  mem_root3.Clear();

  {
    auto guard = client_->get_write_guard_alone();
    // Refcount should be 1 now (only in map)
    EXPECT_EQ(guard.type_contexts().get_use_count(ctx_key.str()), 1);
  }
}

// Test acquire_or_create returns nullptr when create fails (null type_entry)
TEST_F(VictionaryClientTest, AcquireOrCreateFailure) {
  MEM_ROOT mem_root(PSI_NOT_INSTRUMENTED, 1024);

  TypeContextKey ctx_key("NONEXISTENT_TYPE", "test_ext", "1.0.0",
                         TypeParameters());

  {
    auto guard = client_->get_read_guard();

    // Pass nullptr for descriptor - create() should fail
    const TypeContext *ctx =
        guard.acquire_or_create_type_context(ctx_key, mem_root, nullptr);

    EXPECT_EQ(ctx, nullptr);
  }

  {
    auto guard = client_->get_read_guard();

    // Entry should not be in the map
    EXPECT_EQ(guard.type_contexts().get_committed(ctx_key), nullptr);
  }
}

// Test acquire_or_create with TypeParameters
TEST_F(VictionaryClientTest, AcquireOrCreateWithParameters) {
  villagesql::VictionarySession session;

  // Create a TypeDescriptor for the type
  TypeDescriptor type_desc(TypeDescriptorKey("VECTOR", "vector_ext", "2.0.0"));

  {
    auto guard = client_->get_write_guard();
    guard.type_descriptors().MarkForInsertion(session, std::move(type_desc));
  }
  client_->commit_all_tables(session);

  MEM_ROOT mem_root(PSI_NOT_INSTRUMENTED, 1024);

  // Create different TypeContextKeys with different parameters
  TypeParameters params1 = TypeParameters::from_raw("dimension=1536");
  TypeParameters params2 = TypeParameters::from_raw("dimension=3");

  TypeContextKey ctx_key1("VECTOR", "vector_ext", "2.0.0", params1);
  TypeContextKey ctx_key2("VECTOR", "vector_ext", "2.0.0", params2);

  const TypeContext *ctx1 = nullptr;
  const TypeContext *ctx2 = nullptr;

  {
    auto guard = client_->get_read_guard();

    TypeDescriptorKey desc_key("VECTOR", "vector_ext", "2.0.0");
    const TypeDescriptor *desc_ptr =
        guard.type_descriptors().get_committed(desc_key);
    ASSERT_NE(desc_ptr, nullptr);

    // Create two contexts with different parameters
    ctx1 = guard.acquire_or_create_type_context(ctx_key1, mem_root, desc_ptr);
    ctx2 = guard.acquire_or_create_type_context(ctx_key2, mem_root, desc_ptr);

    ASSERT_NE(ctx1, nullptr);
    ASSERT_NE(ctx2, nullptr);

    // They should be different entries
    EXPECT_NE(ctx1, ctx2);

    // Verify parameters are preserved
    EXPECT_EQ(ctx1->parameters().str(), "dimension=1536");
    EXPECT_EQ(ctx2->parameters().str(), "dimension=3");
  }

  {
    auto guard = client_->get_read_guard();

    // Both should be in the map
    EXPECT_EQ(guard.type_contexts().get_committed(ctx_key1), ctx1);
    EXPECT_EQ(guard.type_contexts().get_committed(ctx_key2), ctx2);
  }
}

// ===== SpParamEntry / sp_params() Tests =====

// Test SpParamEntry basic construction and defaults
TEST_F(VictionaryClientTest, SpParamEntryBasics) {
  SpParamKey key("mydb", "my_proc", "param1");
  SpParamEntry entry(key, "test_ext", "1.0", "VECTOR", "{}");

  EXPECT_EQ(entry.db_name(), "mydb");
  EXPECT_EQ(entry.sp_name(), "my_proc");
  EXPECT_EQ(entry.param_name(), "param1");
  EXPECT_EQ(entry.extension_name, "test_ext");
  EXPECT_EQ(entry.extension_version, "1.0");
  EXPECT_EQ(entry.type_name, "VECTOR");
  EXPECT_EQ(entry.type_parameters, "{}");
}

// Test SpParamEntry default type_parameters is "{}"
TEST_F(VictionaryClientTest, SpParamEntryDefaultTypeParameters) {
  SpParamKey key("mydb", "my_proc", "param1");
  SpParamEntry entry(key, "test_ext", "1.0", "VECTOR");
  EXPECT_EQ(entry.type_parameters, "{}");

  // Default-constructed entry also has "{}"
  SpParamEntry default_entry;
  EXPECT_EQ(default_entry.type_parameters, "{}");
}

// Test SpParamKey normalization
TEST_F(VictionaryClientTest, SpParamKeyNormalization) {
  int original_setting = lower_case_table_names;
  test_set_lower_case_table_names(1);

  SpParamKey key1("MyDB", "MyProc", "MyParam");
  SpParamKey key2("mydb", "myproc", "myparam");

  // With lower_case_table_names=1 both should produce the same key
  EXPECT_EQ(key1.str(), key2.str());

  test_set_lower_case_table_names(original_setting);
}

// Test sp_params insert, commit, and lookup
TEST_F(VictionaryClientTest, SpParamInsertAndLookup) {
  villagesql::VictionarySession session;

  SpParamKey key("testdb", "test_proc", "p1");
  SpParamEntry entry(key, "test_ext", "1.0", "VECTOR", "{\"dim\":\"3\"}");

  {
    auto guard = client_->get_write_guard();
    EXPECT_FALSE(guard.sp_params().MarkForInsertion(session, std::move(entry)));
  }
  client_->commit_all_tables(session);

  {
    auto guard = client_->get_read_guard();
    const SpParamEntry *result = guard.sp_params().get_committed(key);
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->extension_name, "test_ext");
    EXPECT_EQ(result->type_name, "VECTOR");
    EXPECT_EQ(result->type_parameters, "{\"dim\":\"3\"}");
  }
}

// Test sp_params prefix query finds all params for a stored procedure
TEST_F(VictionaryClientTest, SpParamPrefixQuery) {
  villagesql::VictionarySession session;

  SpParamEntry p1(SpParamKey("db1", "proc1", "param1"), "ext1", "1.0",
                  "VECTOR");
  SpParamEntry p2(SpParamKey("db1", "proc1", "param2"), "ext1", "1.0",
                  "VECTOR");
  SpParamEntry p3(SpParamKey("db1", "proc2", "param1"), "ext1", "1.0",
                  "VECTOR");

  {
    auto guard = client_->get_write_guard();
    guard.sp_params().MarkForInsertion(session, std::move(p1));
    guard.sp_params().MarkForInsertion(session, std::move(p2));
    guard.sp_params().MarkForInsertion(session, std::move(p3));
  }
  client_->commit_all_tables(session);

  {
    auto guard = client_->get_read_guard();
    auto results = guard.sp_params().get_prefix_committed(
        SpParamKeyPrefix("db1", "proc1"));
    EXPECT_EQ(results.size(), 2);

    auto all = guard.sp_params().get_prefix_committed(
        SpParamKeyPrefix("db1", "proc2"));
    EXPECT_EQ(all.size(), 1);
  }
}

// Test sp_params delete by key
TEST_F(VictionaryClientTest, SpParamDelete) {
  villagesql::VictionarySession session;

  SpParamKey key("db1", "proc1", "param1");
  SpParamEntry entry(key, "ext1", "1.0", "VECTOR");

  {
    auto guard = client_->get_write_guard();
    guard.sp_params().MarkForInsertion(session, std::move(entry));
  }
  client_->commit_all_tables(session);

  villagesql::VictionarySession session2;
  {
    auto guard = client_->get_write_guard();
    EXPECT_FALSE(guard.sp_params().MarkForDeletion(session2, key));
  }
  client_->commit_all_tables(session2);

  {
    auto guard = client_->get_read_guard();
    EXPECT_EQ(guard.sp_params().get_committed(key), nullptr);
  }
}

// Test sp_params rollback discards pending entries
TEST_F(VictionaryClientTest, SpParamRollback) {
  villagesql::VictionarySession session;

  SpParamKey key("db1", "proc1", "param1");
  SpParamEntry entry(key, "ext1", "1.0", "VECTOR");

  {
    auto guard = client_->get_write_guard();
    guard.sp_params().MarkForInsertion(session, std::move(entry));
  }
  client_->rollback_all_tables(session);

  {
    auto guard = client_->get_read_guard();
    EXPECT_EQ(guard.sp_params().get_committed(key), nullptr);
  }
}

// Test the invariant that persisting SP params does not leave uncommitted
// entries on other system tables. This mirrors the assert in
// PersistCustomSpParams() in metadata_modifier.cc.
TEST_F(VictionaryClientTest, SpParamOnlyHasUncommittedOnSpParams) {
  villagesql::VictionarySession session;

  SpParamEntry entry(SpParamKey("db1", "proc1", "param1"), "ext1", "1.0",
                     "VECTOR");

  {
    auto guard = client_->get_write_guard();
    guard.sp_params().MarkForInsertion(session, std::move(entry));

    // Verify only sp_params has uncommitted entries — the invariant relied upon
    // in PersistCustomSpParams() which only opens custom_sp_params.
    EXPECT_TRUE(guard.sp_params().has_uncommitted(session));
    EXPECT_FALSE(guard.columns().has_uncommitted(session));
    EXPECT_FALSE(guard.properties().has_uncommitted(session));
    EXPECT_FALSE(guard.extensions().has_uncommitted(session));
  }

  client_->rollback_all_tables(session);
}

// How long a call may take before the test decides it is blocked.
static constexpr std::chrono::seconds kNoLockWaitLimit{5};

// A session's pending operations follow mark / commit / rollback, and each
// session's are its own: they are readable without any victionary guard.
TEST_F(VictionaryClientTest, UncommittedOperationsPerSession) {
  villagesql::VictionarySession session;
  villagesql::VictionarySession other_session;

  EXPECT_FALSE(session.has_uncommitted());
  EXPECT_FALSE(other_session.has_uncommitted());

  {
    auto guard = client_->get_write_guard();
    ColumnEntry entry1(ColumnKey("testdb", "counttable", "col1"));
    ColumnEntry entry2(ColumnKey("testdb", "counttable", "col2"));
    ColumnEntry entry3(ColumnKey("testdb", "counttable", "col3"));
    guard.columns().MarkForInsertion(session, std::move(entry1));
    guard.columns().MarkForInsertion(session, std::move(entry2));
    guard.columns().MarkForInsertion(other_session, std::move(entry3));
  }
  EXPECT_EQ(session.uncommitted<ColumnEntry>().size(), 2u);
  EXPECT_EQ(other_session.uncommitted<ColumnEntry>().size(), 1u);
  EXPECT_TRUE(session.has_uncommitted());
  EXPECT_TRUE(other_session.has_uncommitted());

  // Committing one session leaves the other session's operation pending.
  client_->commit_all_tables(session);
  EXPECT_FALSE(session.has_uncommitted());
  EXPECT_EQ(other_session.uncommitted<ColumnEntry>().size(), 1u);
  {
    auto guard = client_->get_read_guard();
    EXPECT_EQ(guard.columns()
                  .get_prefix_committed(ColumnKeyPrefix("testdb", "counttable"))
                  .size(),
              2u);
  }

  client_->rollback_all_tables(other_session);
  EXPECT_FALSE(other_session.has_uncommitted());

  // A staged DELETE is pending too, in whichever map it was marked.
  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForDeletion(session,
                                    ColumnKey("testdb", "counttable", "col1"));
  }
  EXPECT_TRUE(session.has_uncommitted());
  EXPECT_TRUE(session.uncommitted<SpParamEntry>().empty());

  // clear_all_tables() removes the committed entries only: pending
  // operations belong to their session.
  client_->clear_all_tables();
  EXPECT_TRUE(session.has_uncommitted());
  client_->rollback_all_tables(session);
  EXPECT_FALSE(session.has_uncommitted());
}

// rollback_all_tables_to() removes only the operations marked after the
// savepoint, and the earlier one still commits.
TEST_F(VictionaryClientTest, UncommittedOperationsRollbackTo) {
  villagesql::VictionarySession session;

  VictionaryClient::Savepoint savepoint{};
  {
    auto guard = client_->get_write_guard();
    ColumnEntry entry1(ColumnKey("testdb", "savepointtable", "col1"));
    guard.columns().MarkForInsertion(session, std::move(entry1));
    savepoint = guard.savepoint_all_tables(session);
    ColumnEntry entry2(ColumnKey("testdb", "savepointtable", "col2"));
    ColumnEntry entry3(ColumnKey("testdb", "savepointtable", "col3"));
    guard.columns().MarkForInsertion(session, std::move(entry2));
    guard.columns().MarkForInsertion(session, std::move(entry3));
  }
  EXPECT_EQ(session.uncommitted<ColumnEntry>().size(), 3u);

  {
    auto guard = client_->get_write_guard();
    guard.rollback_all_tables_to(session, savepoint);
  }
  EXPECT_EQ(session.uncommitted<ColumnEntry>().size(), 1u);
  EXPECT_TRUE(session.has_uncommitted());

  client_->commit_all_tables(session);
  EXPECT_FALSE(session.has_uncommitted());
  {
    auto guard = client_->get_read_guard();
    EXPECT_EQ(
        guard.columns()
            .get_prefix_committed(ColumnKeyPrefix("testdb", "savepointtable"))
            .size(),
        1u);
  }
}

// A savepoint taken before the session marked anything rolls back to nothing.
TEST_F(VictionaryClientTest, RollbackToSavepointBeforeFirstMark) {
  villagesql::VictionarySession session;

  VictionaryClient::Savepoint savepoint{};
  {
    auto guard = client_->get_write_guard();
    savepoint = guard.savepoint_all_tables(session);
    ColumnEntry entry(ColumnKey("testdb", "savepointtable", "col1"));
    guard.columns().MarkForInsertion(session, std::move(entry));
    guard.rollback_all_tables_to(session, savepoint);
  }
  EXPECT_FALSE(session.has_uncommitted());
}

// Pending operations go away with their session: nothing of them reaches
// the committed entries.
TEST_F(VictionaryClientTest, UncommittedOperationsEndWithSession) {
  {
    villagesql::VictionarySession session;
    auto guard = client_->get_write_guard();
    ColumnEntry entry(ColumnKey("testdb", "gonetable", "col1"));
    guard.columns().MarkForInsertion(session, std::move(entry));
    EXPECT_NE(guard.columns().get(
                  session, ColumnKey("testdb", "gonetable", "col1").str()),
              nullptr);
  }
  auto guard = client_->get_read_guard();
  EXPECT_TRUE(guard.columns()
                  .get_prefix_committed(ColumnKeyPrefix("testdb", "gonetable"))
                  .empty());
}

// A session with nothing pending must not wait for writers at commit or
// rollback, even while another session has operations pending: both calls
// complete while another thread holds a write guard.
TEST_F(VictionaryClientTest, TransactionEndDoesNotLockWhenNothingPending) {
  villagesql::VictionarySession session;
  villagesql::VictionarySession other_session;
  {
    auto guard = client_->get_write_guard();
    ColumnEntry entry(ColumnKey("testdb", "othertable", "col1"));
    guard.columns().MarkForInsertion(other_session, std::move(entry));
  }
  ASSERT_FALSE(session.has_uncommitted());
  ASSERT_TRUE(other_session.has_uncommitted());

  std::future<void> done;
  std::future_status status;
  {
    auto guard = client_->get_write_guard();
    done = std::async(std::launch::async, [&]() {
      client_->commit_all_tables(session);
      client_->rollback_all_tables(session);
    });
    status = done.wait_for(kNoLockWaitLimit);
  }  // write guard ended: a blocked call can now finish
  done.get();
  EXPECT_EQ(status, std::future_status::ready);

  // The other session's operation is untouched.
  EXPECT_EQ(other_session.uncommitted<ColumnEntry>().size(), 1u);
  client_->rollback_all_tables(other_session);
}

// With an operation pending, commit still applies it.
TEST_F(VictionaryClientTest, TransactionEndStillAppliesPendingOperations) {
  villagesql::VictionarySession session;
  {
    auto guard = client_->get_write_guard();
    ColumnEntry entry(ColumnKey("testdb", "pendingtable", "col1"));
    guard.columns().MarkForInsertion(session, std::move(entry));
  }
  client_->commit_all_tables(session);
  {
    auto guard = client_->get_read_guard();
    EXPECT_EQ(
        guard.columns()
            .get_prefix_committed(ColumnKeyPrefix("testdb", "pendingtable"))
            .size(),
        1u);
  }
  EXPECT_FALSE(session.has_uncommitted());
}

// A snapshot that is kept alive does not change when a later commit
// publishes the next one: it still reads the entries, and the generation, of
// the moment it was published.
TEST_F(VictionaryClientTest, SnapshotUnchangedByLaterCommit) {
  villagesql::VictionarySession session;
  ColumnKey key1("snapdb", "t1", "col1");
  ColumnKey key2("snapdb", "t1", "col2");

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session, ColumnEntry(key1));
  }
  client_->commit_all_tables(session);

  auto before_pin = pin_snapshot();
  const VictionarySnapshot *before = before_pin->get();
  const ColumnEntry *col1 = nullptr;
  {
    auto guard = client_->get_read_guard();
    EXPECT_EQ(guard.generation(), before->generation());
    EXPECT_EQ(guard.generation(), villagesql::VictionaryGeneration());
    col1 = guard.columns().get_committed(key1);
    ASSERT_NE(col1, nullptr);
  }

  // Insert one column and delete the other.
  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session, ColumnEntry(key2));
    guard.columns().MarkForDeletion(session, key1);
  }
  client_->commit_all_tables(session);

  auto after_pin = pin_snapshot();
  const VictionarySnapshot *after = after_pin->get();
  EXPECT_NE(before, after);
  EXPECT_GT(after->generation(), before->generation());
  EXPECT_EQ(after->generation(), villagesql::VictionaryGeneration());

  auto guard = client_->get_read_guard();
  EXPECT_EQ(before->columns().get_committed(key1), col1);
  EXPECT_EQ(before->columns().get_committed(key2), nullptr);
  EXPECT_EQ(after->columns().get_committed(key1), nullptr);
  EXPECT_NE(after->columns().get_committed(key2), nullptr);
  EXPECT_EQ(&guard.columns(), &after->columns());
}

// The committed map's keys view the keys inside the entries. Committing an
// update under the same key frees the old entry, whose key the map viewed,
// so the map must view the new entry's key from then on.
TEST_F(VictionaryClientTest, CommittedUpdateUnderSameKeyRekeysEntry) {
  villagesql::VictionarySession session;
  ColumnKey key("rekeydb", "t1", "col1");

  ColumnEntry v1(key);
  v1.type_name = "TYPE1";
  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(session, std::move(v1));
  }
  client_->commit_all_tables(session);

  ColumnEntry v2(key);
  v2.type_name = "TYPE2";
  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForUpdate(session, std::move(v2), key);
  }
  client_->commit_all_tables(session);

  auto guard = client_->get_read_guard();
  const ColumnEntry *found = guard.columns().get_committed(key);
  ASSERT_NE(found, nullptr);
  EXPECT_EQ(found->type_name, "TYPE2");

  std::vector<const ColumnEntry *> prefix =
      guard.columns().get_prefix_committed(ColumnKeyPrefix("rekeydb", "t1"));
  ASSERT_EQ(prefix.size(), 1u);
  EXPECT_EQ(prefix[0], found);
}

// A commit copies only the maps it changes: the next snapshot shares the
// others with the one before.
TEST_F(VictionaryClientTest, SnapshotSharesUnchangedMaps) {
  villagesql::VictionarySession session;

  auto before_pin = pin_snapshot();
  const VictionarySnapshot *before = before_pin->get();
  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(
        session, ColumnEntry(ColumnKey("snapdb", "t2", "col1")));
  }
  client_->commit_all_tables(session);
  auto after_pin = pin_snapshot();
  const VictionarySnapshot *after = after_pin->get();

  EXPECT_NE(&before->columns(), &after->columns());
  EXPECT_EQ(&before->properties(), &after->properties());
  EXPECT_EQ(&before->sp_params(), &after->sp_params());
  EXPECT_EQ(&before->extensions(), &after->extensions());
  EXPECT_EQ(&before->type_descriptors(), &after->type_descriptors());
  EXPECT_EQ(&before->type_contexts(), &after->type_contexts());
  EXPECT_EQ(&before->custom_indexes(), &after->custom_indexes());
}

// Commit and rollback of a session with nothing pending, and a rollback of
// pending operations, publish nothing: the snapshot stays the same one.
TEST_F(VictionaryClientTest, SnapshotNotReplacedWithoutChanges) {
  villagesql::VictionarySession session;

  auto before_pin = pin_snapshot();
  const VictionarySnapshot *before = before_pin->get();
  client_->commit_all_tables(session);
  client_->rollback_all_tables(session);
  EXPECT_EQ(pin_snapshot()->get(), before);

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(
        session, ColumnEntry(ColumnKey("snapdb", "t3", "col1")));
  }
  client_->rollback_all_tables(session);
  EXPECT_EQ(pin_snapshot()->get(), before);
}

// Creating a TypeContext on first use publishes a snapshot that has it and
// leaves the generation alone. The creating guard goes on reading its own
// snapshot. A second request for the same context publishes nothing.
TEST_F(VictionaryClientTest, ContextCreationPublishesSnapshot) {
  villagesql::VictionarySession session;
  {
    auto guard = client_->get_write_guard();
    guard.type_descriptors().MarkForInsertion(
        session,
        TypeDescriptor(TypeDescriptorKey("SNAP_TYPE", "snap_ext", "1.0.0")));
  }
  client_->commit_all_tables(session);

  auto before_pin = pin_snapshot();
  const VictionarySnapshot *before = before_pin->get();
  const uint64_t generation = villagesql::VictionaryGeneration();
  TypeContextKey ctx_key("SNAP_TYPE", "snap_ext", "1.0.0", TypeParameters());

  std::shared_ptr<const TypeContext> created;
  {
    auto guard = client_->get_read_guard();
    const TypeDescriptor *descriptor =
        guard.type_descriptors().get_committed(ctx_key.descriptor_key());
    ASSERT_NE(descriptor, nullptr);
    EXPECT_EQ(guard.type_contexts().get_committed(ctx_key), nullptr);

    created = guard.get_or_create_type_context(ctx_key, descriptor);
    ASSERT_NE(created, nullptr);

    // The guard still reads the snapshot from before the creation.
    EXPECT_EQ(&guard.type_contexts(), &before->type_contexts());
    EXPECT_EQ(guard.type_contexts().get_committed(ctx_key), nullptr);
    EXPECT_EQ(guard.type_descriptors().get_committed(ctx_key.descriptor_key()),
              descriptor);
    EXPECT_EQ(guard.generation(), generation);
  }
  EXPECT_EQ(villagesql::VictionaryGeneration(), generation);

  auto after_pin = pin_snapshot();
  const VictionarySnapshot *after = after_pin->get();
  EXPECT_NE(before, after);
  EXPECT_EQ(&before->type_descriptors(), &after->type_descriptors());
  {
    auto guard = client_->get_read_guard();
    EXPECT_EQ(guard.type_contexts().get_committed(ctx_key), created.get());

    const TypeDescriptor *descriptor =
        guard.type_descriptors().get_committed(ctx_key.descriptor_key());
    EXPECT_EQ(guard.get_or_create_type_context(ctx_key, descriptor), created);
  }
  EXPECT_EQ(pin_snapshot()->get(), after);
}

// A context is not created for a descriptor that a commit has removed since
// the guard read it: the context would point at a descriptor that nothing
// keeps, and no later commit would remove it.
TEST_F(VictionaryClientTest, ContextNotCreatedForRemovedDescriptor) {
  villagesql::VictionarySession session;
  TypeDescriptorKey descriptor_key("GONE_TYPE", "gone_ext", "1.0.0");
  TypeContextKey ctx_key("GONE_TYPE", "gone_ext", "1.0.0", TypeParameters());
  {
    auto guard = client_->get_write_guard();
    guard.type_descriptors().MarkForInsertion(session,
                                              TypeDescriptor(descriptor_key));
  }
  client_->commit_all_tables(session);

  {
    auto guard = client_->get_read_guard();
    const TypeDescriptor *descriptor =
        guard.type_descriptors().get_committed(descriptor_key);
    ASSERT_NE(descriptor, nullptr);

    // The descriptor is removed while the guard still reads it.
    guard.type_descriptors().MarkForDeletion(session, descriptor_key);
    client_->commit_all_tables(session);
    EXPECT_EQ(guard.type_descriptors().get_committed(descriptor_key),
              descriptor);

    EXPECT_EQ(guard.get_or_create_type_context(ctx_key, descriptor), nullptr);
  }

  auto guard = client_->get_read_guard();
  EXPECT_EQ(guard.type_descriptors().get_committed(descriptor_key), nullptr);
  EXPECT_EQ(guard.type_contexts().get_committed(ctx_key), nullptr);
}

// How long the tests below watch a wait that must not end, before they let
// it end.
static constexpr std::chrono::milliseconds kStillWaitingAfter{200};

// A read guard takes no lock. It goes on reading its snapshot while other
// sessions commit, and a guard taken while the thread already holds one
// reads the same snapshot.
TEST_F(VictionaryClientTest, ReadGuardReadsOneSnapshot) {
  villagesql::VictionarySession session;
  ColumnKey key("guarddb", "t1", "col1");

  {
    auto guard = client_->get_read_guard();
    EXPECT_EQ(guard.columns().get_committed(key), nullptr);

    // A commit, here by this thread, is not held up by the guard.
    guard.columns().MarkForInsertion(session, ColumnEntry(key));
    client_->commit_all_tables(session);

    EXPECT_EQ(guard.columns().get_committed(key), nullptr);
    auto nested = client_->get_read_guard();
    EXPECT_EQ(&nested.columns(), &guard.columns());
    EXPECT_EQ(nested.columns().get_committed(key), nullptr);

    // The replaced snapshot is kept for as long as the guards read it.
    EXPECT_EQ(retired_snapshot_count(), 1u);
  }
  EXPECT_EQ(retired_snapshot_count(), 0u);

  auto guard = client_->get_read_guard();
  EXPECT_NE(guard.columns().get_committed(key), nullptr);
}

// A replaced snapshot is kept for the readers that are on it, and freed as
// soon as the last of them leaves: no write is needed for that.
TEST_F(VictionaryClientTest, ReplacedSnapshotFreedWhenLastReaderLeaves) {
  villagesql::VictionarySession session;

  std::promise<void> reading;
  std::promise<void> stop;
  std::thread reader([&] {
    auto guard = client_->get_read_guard();
    reading.set_value();
    stop.get_future().wait();
  });
  reading.get_future().wait();

  {
    auto guard = client_->get_read_guard();
    guard.columns().MarkForInsertion(
        session, ColumnEntry(ColumnKey("guarddb", "t5", "col1")));
  }
  client_->commit_all_tables(session);
  EXPECT_EQ(retired_snapshot_count(), 1u);

  stop.set_value();
  reader.join();
  EXPECT_EQ(retired_snapshot_count(), 0u);
}

// A reader never waits for a writer. If its replaced snapshot's last reader
// leaves while another thread holds a write guard, the snapshot is freed
// when that guard ends.
TEST_F(VictionaryClientTest, ReplacedSnapshotFreedWhenWriteGuardEnds) {
  villagesql::VictionarySession session;

  std::promise<void> reading;
  std::promise<void> stop;
  std::thread reader([&] {
    auto guard = client_->get_read_guard();
    reading.set_value();
    stop.get_future().wait();
  });
  reading.get_future().wait();

  {
    auto guard = client_->get_read_guard();
    guard.columns().MarkForInsertion(
        session, ColumnEntry(ColumnKey("guarddb", "t6", "col1")));
  }
  client_->commit_all_tables(session);

  {
    auto guard = client_->get_write_guard();
    EXPECT_EQ(retired_snapshot_count_under_write_guard(), 1u);

    // The reader leaves without waiting for the write guard.
    stop.set_value();
    reader.join();
    EXPECT_EQ(retired_snapshot_count_under_write_guard(), 1u);
  }
  EXPECT_EQ(retired_snapshot_count(), 0u);
}

// A thread that reads through a guard while another thread commits keeps
// reading what it had: the entries of its snapshot stay alive and unchanged.
TEST_F(VictionaryClientTest, ReaderRunsThroughCommitOfAnotherThread) {
  villagesql::VictionarySession session;
  ColumnKey key("guarddb", "t2", "col1");
  {
    auto guard = client_->get_write_guard();
    ColumnEntry entry(key);
    entry.type_name = "BEFORE";
    guard.columns().MarkForInsertion(session, std::move(entry));
  }
  client_->commit_all_tables(session);

  std::promise<void> reading;
  std::promise<void> committed;
  std::string seen_after_commit;
  std::thread reader([&] {
    auto guard = client_->get_read_guard();
    const ColumnEntry *entry = guard.columns().get_committed(key);
    reading.set_value();
    committed.get_future().wait();
    if (entry != nullptr) seen_after_commit = entry->type_name;
  });
  reading.get_future().wait();

  // Delete the entry the reader holds; nothing waits for the reader.
  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForDeletion(session, key);
  }
  client_->commit_all_tables(session);
  {
    auto guard = client_->get_read_guard();
    EXPECT_EQ(guard.columns().get_committed(key), nullptr);
  }

  committed.set_value();
  reader.join();
  EXPECT_EQ(seen_after_commit, "BEFORE");
}

// Readers of the published snapshot do not hold up a write guard of either
// kind.
TEST_F(VictionaryClientTest, WriteGuardNotHeldUpByReaders) {
  auto guard = client_->get_read_guard();

  std::future<void> done = std::async(std::launch::async, [&] {
    {
      auto write_guard = client_->get_write_guard();
    }
    {
      auto write_guard = client_->get_write_guard_alone();
    }
  });
  EXPECT_EQ(done.wait_for(kNoLockWaitLimit), std::future_status::ready);
  done.get();
}

// get_write_guard_alone() is granted only once no thread reads a replaced
// snapshot, so that the snapshot it reads is the only one alive. A plain
// write guard does not wait for such a reader.
TEST_F(VictionaryClientTest, WriteGuardAloneWaitsForReadersOfReplacedSnapshot) {
  villagesql::VictionarySession session;

  std::promise<void> reading;
  std::promise<void> stop;
  std::thread reader([&] {
    auto guard = client_->get_read_guard();
    reading.set_value();
    stop.get_future().wait();
  });
  reading.get_future().wait();

  // A commit replaces the snapshot the reader is on.
  {
    auto guard = client_->get_read_guard();
    guard.columns().MarkForInsertion(
        session, ColumnEntry(ColumnKey("guarddb", "t3", "col1")));
  }
  client_->commit_all_tables(session);

  {
    auto write_guard = client_->get_write_guard();
  }

  std::future<void> done = std::async(std::launch::async, [&] {
    auto write_guard = client_->get_write_guard_alone();
  });
  EXPECT_EQ(done.wait_for(kStillWaitingAfter), std::future_status::timeout);

  stop.set_value();
  EXPECT_EQ(done.wait_for(kNoLockWaitLimit), std::future_status::ready);
  reader.join();
  done.get();
}

// While get_write_guard_alone() waits for readers it does not keep writers
// out: a reader that needs to create a context, and so to become a writer,
// gets to finish, and only then is the write guard granted.
TEST_F(VictionaryClientTest, ReaderCanCreateContextWhileWriteGuardWaits) {
  villagesql::VictionarySession session;
  TypeContextKey ctx_key("WAIT_TYPE", "wait_ext", "1.0.0", TypeParameters());
  {
    auto guard = client_->get_write_guard();
    guard.type_descriptors().MarkForInsertion(
        session,
        TypeDescriptor(TypeDescriptorKey("WAIT_TYPE", "wait_ext", "1.0.0")));
  }
  client_->commit_all_tables(session);

  std::promise<void> reading;
  std::promise<void> create;
  std::shared_ptr<const TypeContext> created;
  std::thread reader([&] {
    auto guard = client_->get_read_guard();
    const TypeDescriptor *descriptor =
        guard.type_descriptors().get_committed(ctx_key.descriptor_key());
    reading.set_value();
    create.get_future().wait();
    created = guard.get_or_create_type_context(ctx_key, descriptor);
  });
  reading.get_future().wait();

  // Replace the snapshot the reader is on, then ask for a write guard.
  {
    auto guard = client_->get_read_guard();
    guard.columns().MarkForInsertion(
        session, ColumnEntry(ColumnKey("guarddb", "t4", "col1")));
  }
  client_->commit_all_tables(session);

  std::future<void> done = std::async(std::launch::async, [&] {
    auto write_guard = client_->get_write_guard_alone();
  });
  EXPECT_EQ(done.wait_for(kStillWaitingAfter), std::future_status::timeout);

  create.set_value();
  reader.join();
  EXPECT_NE(created, nullptr);
  EXPECT_EQ(done.wait_for(kNoLockWaitLimit), std::future_status::ready);
  done.get();
}

// The wait for readers of older snapshots returns at once when nothing is
// being read, and when the only reader reads the current snapshot.
TEST_F(VictionaryClientTest, WaitForReadersIgnoresCurrentSnapshot) {
  client_->wait_for_readers_of_older_snapshots();

  std::promise<void> reading;
  std::promise<void> stop;
  std::thread reader([&] {
    auto guard = client_->get_read_guard();
    reading.set_value();
    stop.get_future().wait();
  });
  reading.get_future().wait();

  std::future<void> done = std::async(std::launch::async, [&] {
    client_->wait_for_readers_of_older_snapshots();
  });
  EXPECT_EQ(done.wait_for(kNoLockWaitLimit), std::future_status::ready);

  stop.set_value();
  reader.join();
  done.get();
}

// While a thread still reads a snapshot from before a commit, the wait for
// readers of older snapshots blocks. It ends when that thread stops reading.
// This is what UNINSTALL EXTENSION does between its commit and unloading the
// extension's library.
TEST_F(VictionaryClientTest, WaitForReadersOfOlderSnapshot) {
  villagesql::VictionarySession session;

  std::promise<void> reading;
  std::promise<void> stop;
  std::thread reader([&] {
    auto guard = client_->get_read_guard();
    reading.set_value();
    stop.get_future().wait();
  });
  reading.get_future().wait();

  // The reader's snapshot is still the current one: nothing to wait for.
  client_->wait_for_readers_of_older_snapshots();

  // A commit makes the reader's snapshot an older one.
  {
    auto guard = client_->get_read_guard();
    guard.columns().MarkForInsertion(
        session, ColumnEntry(ColumnKey("waitdb", "t1", "col1")));
  }
  client_->commit_all_tables(session);

  std::future<void> done = std::async(std::launch::async, [&] {
    client_->wait_for_readers_of_older_snapshots();
  });
  EXPECT_EQ(done.wait_for(kStillWaitingAfter), std::future_status::timeout);

  stop.set_value();
  EXPECT_EQ(done.wait_for(kNoLockWaitLimit), std::future_status::ready);
  reader.join();
  done.get();
}

// A thread that read and then exited no longer counts as a reader, and a
// guard that ended no longer counts either.
TEST_F(VictionaryClientTest, WaitForReadersAfterReadersEnd) {
  villagesql::VictionarySession session;

  std::thread reader([&] { auto guard = client_->get_read_guard(); });
  reader.join();
  {
    auto guard = client_->get_read_guard();
  }

  {
    auto guard = client_->get_write_guard();
    guard.columns().MarkForInsertion(
        session, ColumnEntry(ColumnKey("waitdb", "t3", "col1")));
  }
  client_->commit_all_tables(session);

  std::future<void> done = std::async(std::launch::async, [&] {
    client_->wait_for_readers_of_older_snapshots();
  });
  EXPECT_EQ(done.wait_for(kNoLockWaitLimit), std::future_status::ready);
  done.get();
  EXPECT_EQ(retired_snapshot_count(), 0u);
}

#ifndef NDEBUG
// A thread may hold only one write guard: a second one would wait for the
// first forever, so it fails before blocking.
TEST_F(VictionaryClientTest, NestedWriteGuardFails) {
  EXPECT_DEATH_IF_SUPPORTED(
      {
        auto guard = client_->get_write_guard();
        auto nested = client_->get_write_guard();
      },
      "already held by this thread");
}

// get_write_guard_alone() waits for the readers of replaced snapshots, which
// could be this thread's own read guard.
TEST_F(VictionaryClientTest, WriteGuardAloneWhileHoldingReadGuardFails) {
  EXPECT_DEATH_IF_SUPPORTED(
      {
        auto guard = client_->get_read_guard();
        auto nested = client_->get_write_guard_alone();
      },
      "while holding a read guard");
}

// commit_all_tables() becomes a writer, so calling it while holding a write
// guard would self-deadlock. It asserts first, even with nothing to commit.
TEST_F(VictionaryClientTest, CommitAllTablesFailsWithWriteGuardHeld) {
  villagesql::VictionarySession session;
  EXPECT_DEATH_IF_SUPPORTED(
      {
        auto guard = client_->get_write_guard();
        client_->commit_all_tables(session);
      },
      "already held by this thread");
}

// As is creating a context, which a read guard inside a write guard could
// otherwise ask for.
TEST_F(VictionaryClientTest, ContextCreationFailsWithWriteGuardHeld) {
  TypeContextKey ctx_key("NOWRITE_TYPE", "test_ext", "1.0.0", TypeParameters());
  EXPECT_DEATH_IF_SUPPORTED(
      {
        auto guard = client_->get_write_guard();
        auto read_guard = client_->get_read_guard();
        read_guard.get_or_create_type_context(ctx_key, nullptr);
      },
      "already held by this thread");
}
#endif  // NDEBUG

// Resolving a type whose TypeContext already exists does not wait for
// writers: it completes while another thread holds a write guard. If the
// lookup always missed, the resolution would fall through to creating the
// context, as a writer, and wait until the other thread let go.
TEST_F(VictionaryClientTest, ResolveExistingTypeContextWithoutWriting) {
  villagesql::VictionarySession session;

  villagesql::TypeDescriptor desc(
      villagesql::TypeDescriptorKey("READLOCK_TYPE", "readlock_ext", "1.0"),
      VEF_PROTOCOL_1, /*extension_protocol=*/VEF_PROTOCOL_1, 0, 8, 64,
      0,                  // max_persisted_length
      LengthKind::Fixed,  // length_kind
      villagesql::EncodeFunction(test_encode),
      villagesql::DecodeFunction(test_decode),
      villagesql::CompareFunction(test_compare));
  {
    auto guard = client_->get_write_guard();
    ASSERT_FALSE(
        guard.type_descriptors().MarkForInsertion(session, std::move(desc)));
  }
  client_->commit_all_tables(session);

  MEM_ROOT mem_root(PSI_NOT_INSTRUMENTED, 1024);
  const villagesql::TypeParameters params;

  // First resolution creates the TypeContext (as a writer).
  const villagesql::TypeContext *created = nullptr;
  ASSERT_FALSE(villagesql::ResolveTypeToContext("readlock_ext", "READLOCK_TYPE",
                                                params, mem_root, created));
  ASSERT_NE(created, nullptr);

  // Second resolution of the same type and parameters, while another thread
  // holds a write guard.
  const villagesql::TypeContext *found = nullptr;
  bool error = true;
  std::future<void> done;
  std::future_status status;
  {
    auto guard = client_->get_write_guard();
    done = std::async(std::launch::async, [&]() {
      error = villagesql::ResolveTypeToContext("readlock_ext", "READLOCK_TYPE",
                                               params, mem_root, found);
    });
    status = done.wait_for(kNoLockWaitLimit);
  }  // write guard ended: a blocked resolution can now finish
  done.get();
  EXPECT_EQ(status, std::future_status::ready);
  EXPECT_FALSE(error);
  EXPECT_EQ(found, created);

  mem_root.Clear();
}

}  // namespace villagesql_unittest
