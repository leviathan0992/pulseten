/*-------------------------------------------------------------------------
 *
 * Copyright (c) 2026, The PulseTen Authors
 * SPDX-License-Identifier: Apache-2.0
 *
 * storage-t.cc
 *    Tests for the DuckDB store: creating the file, flushing writes with
 *    schema changes and day partitions, reloading, and rollback.
 *
 * Covers: src/storage/storage.cc, src/storage/pt_duckdb.cc
 *
 *-------------------------------------------------------------------------
 */

#include "storage.h"

#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <csignal>
#include <cstdint>
#include <limits>
#include <map>
#include <set>
#include <string>
#include <vector>

#include "db_schema.h"
#include "ingest.h"
#include "pt_duckdb.h"
#include "test_fixture.h"
#include "test_point.h"
#include "test_storage.h"
#include "test_storage_access.h"
#include "test_util.h"
#include "ut.h"
#include "wal.h"

/** Execute a query and read its single integer result.
@return the single integer a query returns, or -1 */
static int64_t query_int(storage &st, const std::string &sql) {
  int64_t v = -1;
  CHECK(test_storage_query_int(st, sql, v).ok());

  return (v);
}

/** Compare the metadata describing two stored database states.
@return true if two states describe the same file contents */
static bool states_equal(const storage_catalog_t &a,
                         const storage_catalog_t &b) {
  if (a.m_flushed_seq != b.m_flushed_seq ||
      a.m_next_table_id != b.m_next_table_id ||
      a.m_time_series_tables.size() != b.m_time_series_tables.size()) {
    return (false);
  }

  std::map<std::string, storage_table_t>::const_iterator t;

  for (t = a.m_time_series_tables.begin(); t != a.m_time_series_tables.end();
       ++t) {
    if (b.m_time_series_tables.count(t->first) == 0) {
      return (false);
    }

    const storage_table_t &x = t->second;
    const storage_table_t &y = b.m_time_series_tables.find(t->first)->second;

    if (x.m_table_id != y.m_table_id || x.initialized() != y.initialized() ||
        x.m_retention_hours != y.m_retention_hours ||
        x.m_partition_duration_hours != y.m_partition_duration_hours ||
        x.m_partitions.size() != y.m_partitions.size() ||
        x.m_schema.m_columns.size() != y.m_schema.m_columns.size()) {
      return (false);
    }

    for (size_t c = 0; c < x.m_schema.m_columns.size(); ++c) {
      const schema_column_t &p = x.m_schema.m_columns[c];
      const schema_column_t &q = y.m_schema.m_columns[c];
      if (p.m_name != q.m_name || p.m_column_type != q.m_column_type ||
          p.m_data_type != q.m_data_type) {
        return (false);
      }
    }
    for (const auto &[hour, p] : x.m_partitions) {
      const auto q = y.m_partitions.find(hour);
      if (q == y.m_partitions.end() ||
          p.m_start_hour != q->second.m_start_hour ||
          p.m_table_name != q->second.m_table_name ||
          p.m_column_count != q->second.m_column_count) {
        return (false);
      }
    }
  }

  return (true);
}

/** A new file has the internal tables and an empty state. */
static void test_open_new() {
  db_status_t status;

  test_dir_t dir;
  storage *st = nullptr;

  status = storage::open(dir.m_path, 24, &st);
  CHECK(status.ok());
  CHECK(status.message().empty());

  const storage_catalog_t &state = st->catalog();
  CHECK(state.m_flushed_seq == 0 && state.m_next_table_id == 1);
  CHECK(state.m_time_series_tables.empty());

  storage::destroy(st);

  status = storage::open(dir.m_path, 24, &st);
  CHECK(status.ok());
  CHECK(st->catalog().m_flushed_seq == 0);

  storage::destroy(st);

  return;
}

/** A nonempty foreign database fails catalog loading without initialization
or changes to its existing table. */
static void test_open_foreign_database() {
  test_dir_t dir;
  const std::string path = dir.file(STORAGE_FILE_NAME);
  duckdb_database native = nullptr;
  duckdb_connection connection = nullptr;
  CHECK(duckdb_open(path.c_str(), &native) == DuckDBSuccess);
  CHECK(duckdb_connect(native, &connection) == DuckDBSuccess);
  CHECK(pt_duckdb_exec(connection,
                       "CREATE TABLE user_table AS SELECT 7::BIGINT AS v")
            .ok());

  duckdb_disconnect(&connection);
  duckdb_close(&native);

  storage *st = nullptr;
  const db_status_t err = storage::open(dir.m_path, 24, &st);
  CHECK(err.code() == DB_ERROR && st == nullptr);
  CHECK(err.message().find("_pt_state") != std::string::npos);

  /* A failed catalog load must release native handles and keep the file. */
  CHECK(duckdb_open(path.c_str(), &native) == DuckDBSuccess);
  CHECK(duckdb_connect(native, &connection) == DuckDBSuccess);

  pt_duckdb_rows_t rows;
  CHECK(pt_duckdb_exec(connection, "SELECT v FROM user_table", rows).ok());
  CHECK(rows.size() == 1 && rows[0][0].m_integer == 7);
  CHECK(pt_duckdb_exec(connection,
                       "SELECT count(*) FROM information_schema.tables "
                       "WHERE table_schema = 'main'",
                       rows)
            .ok());
  CHECK(rows.size() == 1 && rows[0][0].m_integer == 1);

  /* A catalog name alone does not identify the file. */
  REQUIRE(
      pt_duckdb_exec(connection, "ALTER TABLE user_table RENAME TO _pt_tables")
          .ok());
  duckdb_disconnect(&connection);
  duckdb_close(&native);
  CHECK_EQ(storage::open(dir.m_path, 24, &st).code(), DB_ERROR);
  CHECK(st == nullptr);

  /* WAL-shaped directories and symlinks do not identify a PulseTen file. */
  const std::string candidate = dir.file(wal_file_name(1).c_str());
  REQUIRE(os_dir_create(candidate.c_str()).ok());
  CHECK_EQ(storage::open(dir.m_path, 24, &st).code(), DB_ERROR);
  REQUIRE(rmdir(candidate.c_str()) == 0);
  const std::string incomplete = candidate + ".init";
  REQUIRE(symlink(path.c_str(), incomplete.c_str()) == 0);
  CHECK_EQ(storage::open(dir.m_path, 24, &st).code(), DB_ERROR);
  REQUIRE(unlink(incomplete.c_str()) == 0);

  /* A surviving PulseTen WAL identifies a database that lost its catalog. */
  wal *log = nullptr;
  REQUIRE(wal::create(dir.m_path, &log).ok());
  REQUIRE(wal::destroy(log).ok());
  CHECK_EQ(storage::open(dir.m_path, 24, &st).code(), DB_CORRUPTION);
  CHECK(st == nullptr);

  return;
}

/** Foreign objects must survive Open without gaining a PulseTen catalog. */
static void test_foreign_catalog_objects() {
  for (const char *sql :
       {"CREATE VIEW _pt_t1_p0 AS SELECT 1 AS v",
        "CREATE TABLE _pt_columns (notes VARCHAR)",
        "CREATE TABLE _pt_tables (notes VARCHAR); "
        "CREATE TABLE _pt_partitions (notes VARCHAR)",
        "CREATE TABLE _pt_t1_p0 (notes VARCHAR)",
        "CREATE TABLE _pt_t1_p0 (c0 TIMESTAMP)",
        "CREATE TABLE _pt_t1_p0 (c0 BIGINT, c1 BIGINT)",
        "CREATE TABLE _pt_t1_p0 (c0 TIMESTAMP NOT NULL, c1 BIGINT)",
        "CREATE TABLE _pt_t1_p0 (c0 TIMESTAMP, notes VARCHAR)",
        "CREATE TABLE _pt_t1_p0 (c0 TIMESTAMP, c1 INTEGER)",
        "CREATE TABLE _pt_t1_p0 (c0 TIMESTAMP, c1 BIGINT GENERATED ALWAYS AS "
        "(1))",
        "CREATE TABLE _pt_t18446744073709551616_p0 (c0 TIMESTAMP, c1 BIGINT)",
        "CREATE TABLE _pt_t1_n9223372036854775809 (c0 TIMESTAMP, c1 BIGINT)",
        "CREATE TABLE _pt_t1_p999999999 (c0 TIMESTAMP, c1 BIGINT)",
        "CREATE TABLE _pt_t01_p0 (c0 TIMESTAMP, c1 BIGINT)",
        "CREATE SCHEMA telemetry; CREATE TABLE telemetry.readings (v BIGINT)",
        "CREATE SCHEMA telemetry",
        "CREATE SEQUENCE reading_id",
        "CREATE TYPE reading AS ENUM ('ok')",
        "CREATE MACRO sample() AS 1",
        "CREATE MACRO samples() AS TABLE SELECT 1 AS v"}) {
    test_dir_t dir;
    const std::string path = dir.file(STORAGE_FILE_NAME);
    duckdb_database native = nullptr;
    duckdb_connection conn = nullptr;
    REQUIRE(duckdb_open(path.c_str(), &native) == DuckDBSuccess);
    REQUIRE(duckdb_connect(native, &conn) == DuckDBSuccess);
    REQUIRE(pt_duckdb_exec(conn, sql).ok());
    duckdb_disconnect(&conn);
    duckdb_close(&native);

    storage *st = nullptr;
    CHECK_EQ(storage::open(dir.m_path, 24, &st).code(), DB_ERROR);
    storage::destroy(st);

    REQUIRE(duckdb_open(path.c_str(), &native) == DuckDBSuccess);
    REQUIRE(duckdb_connect(native, &conn) == DuckDBSuccess);
    int64_t n = -1;
    REQUIRE(pt_duckdb_query_integer(conn,
                                    "SELECT count(*) FROM duckdb_tables() "
                                    "WHERE table_name = '_pt_state'",
                                    n)
                .ok());
    CHECK_EQ(n, 0);
    duckdb_disconnect(&conn);
    duckdb_close(&native);
  }
}

/** Internal catalog reads must resolve the built-in even when a macro shadows
 * it. */
static void test_catalog_with_current_database_macro() {
  for (const char *sql : {"CREATE MACRO current_database() AS 'archive'",
                          "CREATE MACRO current_database(x) AS x"}) {
    test_dir_t dir;
    storage *st = nullptr;
    REQUIRE(storage::open(dir.m_path, 24, &st).ok());
    REQUIRE(pt_duckdb_exec(st->connection(), "CREATE TABLE readings (v BIGINT)")
                .ok());
    REQUIRE(pt_duckdb_exec(st->connection(), sql).ok());
    storage::destroy(st);

    REQUIRE(storage::open(dir.m_path, 24, &st).ok());
    std::set<std::string> names;
    CHECK(st->read_sql_tables(names).ok());
    CHECK(names.count("readings") == 1);
    bool exists = false;
    CHECK(st->sql_table_exists("readings", exists).ok());
    CHECK(exists);
    storage::destroy(st);
  }
}

/** A surviving catalog or partition table identifies a damaged store. */
static void test_missing_catalog_state() {
  for (const char *sql :
       {"DROP TABLE _pt_state",
        "DROP TABLE _pt_state; DROP TABLE _pt_columns; DROP TABLE "
        "_pt_partitions"}) {
    test_dir_t dir;
    storage *st = nullptr;
    REQUIRE(storage::open(dir.m_path, 24, &st).ok());
    REQUIRE(pt_duckdb_exec(st->connection(), sql).ok());
    storage::destroy(st);

    CHECK_EQ(storage::open(dir.m_path, 24, &st).code(), DB_CORRUPTION);
    CHECK(st == nullptr);
    storage::destroy(st);
  }

  /* Leave only the physical partition created by a write. */
  test_dir_t dir;
  storage *st = nullptr;
  REQUIRE(storage::open(dir.m_path, 24, &st).ok());
  test_catalog_t cat;
  ingest_field_t f = field_int("v", 1);
  ingest_point_t p = point(-1, nullptr, 0, &f, 1);
  storage_write_t w = prepare_catalog_write(cat, "m", &p, 1);
  REQUIRE(test_storage_append(*st, 0, &w, 1).ok());
  REQUIRE(pt_duckdb_exec(st->connection(),
                         "DROP TABLE _pt_state; DROP TABLE _pt_tables; "
                         "DROP TABLE _pt_columns; DROP TABLE _pt_partitions")
              .ok());
  storage::destroy(st);
  CHECK_EQ(storage::open(dir.m_path, 24, &st).code(), DB_CORRUPTION);
  CHECK(st == nullptr);
  storage::destroy(st);
}

/** Sessions leave connections open; stores support repeated close and partial
initialization cleanup. */
static void test_duckdb_ownership() {
  test_dir_t dir;
  storage *st = nullptr;
  REQUIRE(storage::open(dir.m_path, 24, &st).ok());

  CHECK(pt_duckdb_exec(st->connection(), "CREATE TABLE t (v BIGINT)").ok());

  {
    pt_duckdb_session session(st->connection());
    CHECK(session.begin().ok());
    CHECK(
        pt_duckdb_exec(session.connection(), "INSERT INTO t VALUES (1)").ok());
    CHECK(session.commit().ok());
  }

  pt_duckdb_rows_t rows;
  CHECK(pt_duckdb_exec(st->connection(), "SELECT v FROM t", rows).ok());
  CHECK(rows.size() == 1 && rows[0][0].m_integer == 1);

  storage_test_access::close(*st);
  storage_test_access::close(*st);
  storage::destroy(st);

  st = nullptr;
  CHECK(!storage::open(dir.file("missing").c_str(), 24, &st).ok());
  CHECK(st == nullptr);

  return;
}

/** Both execution overloads handle statements by their actual result type,
including writes that return rows. Failed execution clears old output. */
static void test_pt_duckdb_exec() {
  test_dir_t dir;
  storage *st = nullptr;
  CHECK(storage::open(dir.m_path, 24, &st).ok());

  const duckdb_connection conn = st->connection();
  pt_duckdb_rows_t rows;

  CHECK(pt_duckdb_exec(conn, "CREATE TABLE user_table (v BIGINT)").ok());
  CHECK(pt_duckdb_exec(conn, "INSERT INTO user_table VALUES (1)").ok());
  CHECK(pt_duckdb_exec(conn, "SELECT v FROM user_table", rows).ok());
  CHECK(rows.size() == 1 && rows[0][0].m_integer == 1);

  /* A changed-row count is not a returned row set. */
  CHECK(pt_duckdb_exec(conn, "INSERT INTO user_table VALUES (2)", rows).ok());
  CHECK(rows.empty());
  CHECK(pt_duckdb_exec(conn, "INSERT INTO user_table VALUES (3) RETURNING v",
                       rows)
            .ok());
  CHECK(rows.size() == 1 && rows[0][0].m_integer == 3);
  CHECK(pt_duckdb_exec(
            conn, "UPDATE user_table SET v = 4 WHERE v = 3 RETURNING v", rows)
            .ok());
  CHECK(rows.size() == 1 && rows[0][0].m_integer == 4);
  CHECK(pt_duckdb_exec(conn, "DELETE FROM user_table WHERE v = 4 RETURNING v",
                       rows)
            .ok());
  CHECK(rows.size() == 1 && rows[0][0].m_integer == 4);

  CHECK(pt_duckdb_exec(conn, "CREATE TABLE other (v BIGINT)", rows).ok());
  CHECK(rows.empty());
  CHECK(
      pt_duckdb_exec(conn, "SELECT v FROM user_table WHERE false", rows).ok());
  CHECK(rows.empty());
  CHECK(pt_duckdb_exec(conn, "SELECT i FROM range(5000) AS t(i)", rows).ok());
  CHECK(rows.size() == 5000);

  if (rows.size() == 5000) {
    CHECK(rows[0][0].m_integer == 0 && rows[4999][0].m_integer == 4999);
  }

  const db_status_t failed =
      pt_duckdb_exec(conn, "SELECT * FROM missing_exec_table", rows);
  CHECK(failed.code() == DB_ERROR && !failed.message().empty());
  CHECK(rows.empty());

  const std::string diagnostic = failed.message();
  CHECK(pt_duckdb_exec(conn, "SELECT * FROM missing_exec_table").code() ==
        DB_ERROR);
  CHECK(pt_duckdb_exec(conn, "SELECT v FROM user_table ORDER BY v", rows).ok());
  CHECK(rows.size() == 2);

  if (rows.size() == 2) {
    CHECK(rows[0][0].m_integer == 1 && rows[1][0].m_integer == 2);
  }

  CHECK(failed.message() == diagnostic);

  /* Discarding RETURNING output still completes the write. */
  CHECK(pt_duckdb_exec(conn, "INSERT INTO user_table VALUES (5) RETURNING v")
            .ok());
  CHECK(pt_duckdb_exec(conn, "SELECT count(*) FROM user_table", rows).ok());
  CHECK(rows.size() == 1 && rows[0][0].m_integer == 3);

  storage::destroy(st);

  return;
}

/** Scalar integer reads reject strings and preserve unsigned metadata bits. */
static void test_pt_duckdb_query_integer() {
  test_dir_t dir;
  storage *st = nullptr;
  REQUIRE(storage::open(dir.m_path, 24, &st).ok());

  const duckdb_connection conn = st->connection();
  int64_t value = 0;
  CHECK(pt_duckdb_query_integer(conn, "SELECT 42", value).ok());
  CHECK_EQ(value, 42);
  CHECK(pt_duckdb_query_integer(conn, "SELECT true", value).ok());
  CHECK_EQ(value, 1);
  CHECK(pt_duckdb_query_integer(conn, "SELECT 18446744073709551615::UBIGINT",
                                value)
            .ok());
  CHECK_EQ(static_cast<uint64_t>(value), UINT64_MAX);

  for (const char *sql : {"SELECT '42'", "SELECT ''", "SELECT NULL::BIGINT",
                          "SELECT 1 WHERE false", "SELECT 1, 2",
                          "SELECT i FROM range(2) AS t(i)"}) {
    value = 17;
    CHECK(pt_duckdb_query_integer(conn, sql, value).code() == DB_CORRUPTION);
    CHECK_EQ(value, 17);
  }

  storage::destroy(st);

  return;
}

/** An unknown format is rejected without initializing a replacement store. */
static void test_unknown_format() {
  test_dir_t dir;
  storage *st = nullptr;
  CHECK(storage::open(dir.m_path, 24, &st).ok());
  CHECK(pt_duckdb_exec(st->connection(),
                       "UPDATE _pt_state SET format = 4294967295")
            .ok());

  storage::destroy(st);
  const db_status_t err = storage::open(dir.m_path, 24, &st);
  CHECK(err.code() == DB_CORRUPTION);
  CHECK(err.message().find("unsupported format 4294967295") !=
        std::string::npos);
  CHECK(st == nullptr);

  duckdb_database native = nullptr;
  duckdb_connection connection = nullptr;
  CHECK(duckdb_open(dir.file(STORAGE_FILE_NAME).c_str(), &native) ==
        DuckDBSuccess);
  CHECK(duckdb_connect(native, &connection) == DuckDBSuccess);

  pt_duckdb_rows_t rows;
  CHECK(pt_duckdb_exec(connection, "SELECT format FROM _pt_state", rows).ok());
  CHECK(rows.size() == 1 && rows[0][0].m_integer == 4294967295LL);

  duckdb_disconnect(&connection);
  duckdb_close(&native);
}

/** A newer format is reported as such even when its catalog layout differs. */
static void test_newer_format_layout() {
  for (const char *sql : {
           "ALTER TABLE _pt_state ADD COLUMN future UBIGINT",
           "ALTER TABLE _pt_columns ADD COLUMN future UBIGINT",
           "DROP TABLE _pt_tables; DROP TABLE _pt_columns; "
           "DROP TABLE _pt_partitions; "
           "ALTER TABLE _pt_state DROP COLUMN wal_id",
       }) {
    test_dir_t dir;
    storage *st = nullptr;
    REQUIRE(storage::open(dir.m_path, 24, &st).ok());
    REQUIRE(pt_duckdb_exec(st->connection(), sql).ok());
    REQUIRE(pt_duckdb_exec(st->connection(), "UPDATE _pt_state SET format = 2")
                .ok());
    storage::destroy(st);

    const db_status_t err = storage::open(dir.m_path, 24, &st);
    CHECK_EQ(err.code(), DB_CORRUPTION);
    CHECK(err.message().find("unsupported format 2") != std::string::npos);
    CHECK(st == nullptr);
    storage::destroy(st);
  }
}

/** Wrong catalog types are rejected even for NULLs and empty tables. */
static void test_catalog_column_types() {
  for (const char *sql : {
           "ALTER TABLE _pt_state ALTER flushed_seq TYPE BIGINT",
           "ALTER TABLE _pt_columns ALTER kind TYPE BOOLEAN",
           "ALTER TABLE _pt_partitions ALTER n_cols TYPE BIGINT",
           "ALTER TABLE _pt_tables ALTER retention_hours TYPE BOOLEAN",
           "UPDATE _pt_tables SET retention_hours = 24; "
           "ALTER TABLE _pt_tables ALTER retention_hours TYPE BOOLEAN",
       }) {
    test_dir_t dir;
    storage *st = nullptr;
    REQUIRE(storage::open(dir.m_path, 24, &st).ok());
    test_storage_declare(*st, {{"metrics", 24}});
    REQUIRE(pt_duckdb_exec(st->connection(), sql).ok());
    storage::destroy(st);

    CHECK_EQ(storage::open(dir.m_path, 24, &st).code(), DB_CORRUPTION);
    CHECK(st == nullptr);
    storage::destroy(st);
  }
}

/** Open checks catalog nullability even when the affected table is empty. */
static void test_catalog_column_nullability() {
  for (const char *sql :
       {"ALTER TABLE _pt_tables ALTER retention_hours SET NOT NULL",
        "ALTER TABLE _pt_columns ALTER kind DROP NOT NULL"}) {
    test_dir_t dir;
    storage *st = nullptr;
    REQUIRE(storage::open(dir.m_path, 24, &st).ok());
    REQUIRE(pt_duckdb_exec(st->connection(), sql).ok());
    storage::destroy(st);

    CHECK_EQ(storage::open(dir.m_path, 24, &st).code(), DB_CORRUPTION);
    CHECK(st == nullptr);
    storage::destroy(st);
  }
}

/** Generated columns are valid in user tables but break positional catalog
inserts. */
static void test_catalog_generated_column() {
  test_dir_t dir;
  storage *st = nullptr;
  REQUIRE(storage::open(dir.m_path, 24, &st).ok());
  REQUIRE(pt_duckdb_exec(st->connection(),
                         "CREATE TABLE readings (v BIGINT, "
                         "doubled BIGINT GENERATED ALWAYS AS (v * 2))")
              .ok());
  storage::destroy(st);

  REQUIRE(storage::open(dir.m_path, 24, &st).ok());
  REQUIRE(pt_duckdb_exec(st->connection(),
                         "CREATE OR REPLACE TABLE _pt_tables ("
                         "table_id UBIGINT PRIMARY KEY, "
                         "name VARCHAR NOT NULL UNIQUE, "
                         "partition_duration_hours UINTEGER NOT NULL, "
                         "retention_hours UINTEGER GENERATED ALWAYS AS "
                         "(NULL::UINTEGER))")
              .ok());
  storage::destroy(st);

  const db_status_t err = storage::open(dir.m_path, 24, &st);
  CHECK_EQ(err.code(), DB_CORRUPTION);
  CHECK(err.message().find("_pt_tables.retention_hours") != std::string::npos);
  CHECK(st == nullptr);
  storage::destroy(st);
}

/** Invalid metadata is rejected before the next write can use table id zero. */
static void test_zero_table_id() {
  test_dir_t dir;
  storage *st = nullptr;
  CHECK(storage::open(dir.m_path, 24, &st).ok());
  CHECK(
      pt_duckdb_exec(st->connection(), "UPDATE _pt_state SET next_table_id = 0")
          .ok());

  storage::destroy(st);
  CHECK(storage::open(dir.m_path, 24, &st).code() == DB_CORRUPTION);
  CHECK(st == nullptr);

  storage::destroy(st);

  return;
}

/** Invalid stored columns are rejected by both catalog reads and open,
before a caller can restore their schema into a memtable. */
static void test_invalid_stored_schemas() {
  const std::string mutations[] = {
      "DELETE FROM _pt_columns",
      "UPDATE _pt_columns SET table_id = 2",
      "INSERT INTO _pt_columns "
      "SELECT 1, i, 'v' || CAST(i AS VARCHAR), 2, 2 FROM range(2, " +
          std::to_string(SCHEMA_MAX_COLUMNS + 1) + ") AS t(i)",
      "UPDATE _pt_columns SET col_id = 2 WHERE col_id = 1",
      "UPDATE _pt_columns SET name = 'event_time' WHERE col_id = 0",
      "UPDATE _pt_columns SET kind = 2 WHERE col_id = 0",
      "UPDATE _pt_columns SET type = 2 WHERE col_id = 0",
      "UPDATE _pt_columns SET name = 'time' WHERE col_id = 1",
      "UPDATE _pt_columns SET name = 'V' WHERE col_id = 1",
      "UPDATE _pt_columns SET name = '_pt_v' WHERE col_id = 1",
      "UPDATE _pt_columns SET kind = 1 WHERE col_id = 1",
      "UPDATE _pt_columns SET type = 4 WHERE col_id = 1",
      "UPDATE _pt_columns SET kind = 0 WHERE col_id = 1"};

  for (const std::string &mutation : mutations) {
    test_dir_t dir;
    storage *st = nullptr;
    REQUIRE(storage::open(dir.m_path, 24, &st).ok());

    test_catalog_t cat;
    ingest_field_t field = field_int("v", 1);
    ingest_point_t p = point(TEST_BASE_TIME_US, nullptr, 0, &field, 1);
    storage_write_t write = prepare_catalog_write(cat, "m", &p, 1);
    CHECK(test_storage_append(*st, 0, &write, 1).ok());
    CHECK(pt_duckdb_exec(st->connection(), mutation).ok());

    CHECK(pt_duckdb_exec(st->connection(), "BEGIN TRANSACTION").ok());

    storage_catalog_t snapshot;
    const db_status_t read_status =
        storage_catalog_reader(st->connection(), snapshot).read();
    CHECK(read_status.code() == DB_CORRUPTION);
    CHECK(!read_status.message().empty());
    CHECK(pt_duckdb_exec(st->connection(), "ROLLBACK").ok());

    storage::destroy(st);

    const db_status_t open_status = storage::open(dir.m_path, 24, &st);
    CHECK(open_status.code() == DB_CORRUPTION);
    CHECK(!open_status.message().empty());
    CHECK(st == nullptr);

    storage::destroy(st);
  }

  return;
}

/** Table id exhaustion rolls back a flush without wrapping the counter;
existing tables remain writable and the catalog can still be reopened. */
static void test_table_id_exhaustion() {
  test_dir_t dir;
  storage *st = nullptr;
  CHECK(storage::open(dir.m_path, 24, &st).ok());

  const uint64_t exhausted = std::numeric_limits<uint64_t>::max();
  CHECK(
      pt_duckdb_exec(st->connection(), "UPDATE _pt_state SET next_table_id = " +
                                           std::to_string(exhausted - 1))
          .ok());

  storage::destroy(st);
  CHECK(storage::open(dir.m_path, 24, &st).ok());

  test_catalog_t cat;
  ingest_field_t f = field_int("v", 1);
  ingest_point_t p = point(TEST_BASE_TIME_US, nullptr, 0, &f, 1);
  storage_write_t writes[] = {prepare_catalog_write(cat, "last", &p, 1),
                              prepare_catalog_write(cat, "extra", &p, 1)};

  const db_status_t exhausted_status = test_storage_append(*st, 0, writes, 2);
  CHECK(exhausted_status.code() == DB_LIMIT_EXCEEDED);

  if (exhausted_status.code() != DB_LIMIT_EXCEEDED) {
    storage::destroy(st);

    return;
  }

  CHECK(st->catalog().m_flushed_seq == 0);
  CHECK(st->catalog().m_next_table_id == exhausted - 1);
  CHECK(st->catalog().m_time_series_tables.empty());
  CHECK(query_int(*st, "SELECT count(*) FROM _pt_tables") == 0);

  CHECK(test_storage_append(*st, 0, writes, 1).ok());
  CHECK(st->catalog().m_next_table_id == exhausted);
  CHECK(st->catalog().m_time_series_tables.at("last").m_table_id ==
        exhausted - 1);

  storage_write_t existing = prepare_catalog_write(cat, "last", &p, 1);
  CHECK(test_storage_append(*st, 1, &existing, 1).ok());

  storage_write_t extra = prepare_catalog_write(cat, "extra", &p, 1);
  CHECK(test_storage_append(*st, 2, &extra, 1).code() == DB_LIMIT_EXCEEDED);
  CHECK(st->catalog().m_flushed_seq == 2);
  CHECK(st->catalog().m_next_table_id == exhausted);
  CHECK(query_int(*st, "SELECT count(*) FROM _pt_tables") == 1);

  storage::destroy(st);

  CHECK(storage::open(dir.m_path, 24, &st).ok());
  CHECK(st->catalog().m_flushed_seq == 2);
  CHECK(st->catalog().m_next_table_id == exhausted);
  CHECK(st->catalog().m_time_series_tables.size() == 1);

  const std::string physical = st->catalog()
                                   .m_time_series_tables.at("last")
                                   .m_partitions.begin()
                                   ->second.m_table_name;
  CHECK(query_int(*st, "SELECT count(*) FROM " + physical) == 2);

  storage::destroy(st);

  return;
}

/** Flushed writes, added columns and exact times survive a reload, which
gives the same state. */
static void test_flush_and_reload() {
  db_status_t reload_status;

  test_dir_t dir;
  storage *st = nullptr;
  reload_status = storage::open(dir.m_path, 24, &st);
  CHECK(reload_status.ok());

  test_catalog_t cat;

  /* Three cpu points, then one that adds a column, then a mem point. */
  ingest_tag_t host[] = {tag("host", "a")};
  ingest_field_t usage[] = {field_double("usage", 0.5)};
  ingest_field_t more[] = {field_double("usage", 0.75), field_int("cores", 8)};
  ingest_field_t used[] = {field_int("used", 1024)};

  ingest_point_t p1[] = {point(TEST_BASE_TIME_US, host, 1, usage, 1),
                         point(TEST_BASE_TIME_US + 1, host, 1, usage, 1),
                         point(TEST_BASE_TIME_US + 2, host, 1, usage, 1)};

  ingest_point_t p2 = point(TEST_BASE_TIME_US + 3, host, 1, more, 2);
  ingest_point_t p3 = point(TEST_BASE_TIME_US, nullptr, 0, used, 1);

  storage_write_t writes[3];
  writes[0] = prepare_catalog_write(cat, "cpu", p1, 3);
  writes[1] = prepare_catalog_write(cat, "cpu", &p2, 1);
  writes[2] = prepare_catalog_write(cat, "mem", &p3, 1);

  /* The first write alone, then the other two. */
  CHECK(test_storage_append(*st, 0, writes, 1).ok());
  CHECK(st->catalog().m_flushed_seq == 1);
  CHECK(test_storage_append(*st, 1, writes + 1, 2).ok());

  const storage_catalog_t &state = st->catalog();
  CHECK(state.m_flushed_seq == 3);
  CHECK(state.m_time_series_tables.size() == 2);
  const storage_table_t &cpu_table = state.m_time_series_tables.at("cpu");
  CHECK(cpu_table.m_schema.m_columns.size() == 4);
  CHECK(cpu_table.m_partitions.size() == 1);
  CHECK(state.m_time_series_tables.at("mem").m_partitions.size() == 1);

  /* cpu: time, host, usage, cores. The partition was widened for cores;
  the first three rows have NULL there. */
  const std::string cpu =
      storage_partition_name(1, ut_utc_hour(TEST_BASE_TIME_US));

  const storage_partition_t &part =
      cpu_table.m_partitions.at(ut_utc_hour(TEST_BASE_TIME_US));
  CHECK(part.m_table_name == cpu && part.m_column_count == 4);

  CHECK(query_int(*st, "SELECT count(*) FROM " + cpu) == 4);
  CHECK(query_int(*st, "SELECT count(*) FROM " + cpu + " WHERE c3 IS NULL") ==
        3);
  CHECK(query_int(*st, "SELECT max(c3) FROM " + cpu) == 8);
  CHECK(query_int(*st, "SELECT count(*) FROM " + cpu + " WHERE c1 = 'a'") == 4);

  /* The exact microseconds survive. */
  CHECK(query_int(*st, "SELECT epoch_us(max(c0)) FROM " + cpu) ==
        TEST_BASE_TIME_US + 3);

  storage_catalog_t before = state;
  storage::destroy(st);

  /* Reloading gives the same state and latest column directory. */

  reload_status = storage::open(dir.m_path, 24, &st);
  CHECK(reload_status.ok());
  CHECK(reload_status.message().empty());
  CHECK(states_equal(before, st->catalog()));

  const schema_t &schema =
      st->catalog().m_time_series_tables.find("cpu")->second.m_schema;
  CHECK(schema.m_columns.size() == 4);
  CHECK(schema.m_columns[3].m_name == "cores" &&
        schema.m_columns[3].m_data_type == data_type_t::BIGINT);

  storage::destroy(st);

  return;
}

/** One write spanning three UTC days, one before 1970, lands in three
partitions. */
static void test_day_partitions() {
  test_dir_t dir;
  storage *st = nullptr;
  CHECK(storage::open(dir.m_path, 24, &st).ok());

  /* One write across three UTC days, one of them before 1970. */
  ingest_field_t f[] = {field_int("v", 1)};
  ingest_point_t points[] = {point(-1, nullptr, 0, f, 1),
                             point(0, nullptr, 0, f, 1),
                             point(UT_DAY_US - 1, nullptr, 0, f, 1),
                             point(UT_DAY_US, nullptr, 0, f, 1)};

  test_catalog_t cat;
  storage_write_t w = prepare_catalog_write(cat, "m", points, 4);
  CHECK(test_storage_append(*st, 0, &w, 1).ok());

  const storage_catalog_t &state = st->catalog();
  CHECK(state.m_time_series_tables.at("m").m_partitions.size() == 3);
  CHECK(query_int(*st, "SELECT count(*) FROM _pt_t1_n24") == 1);
  CHECK(query_int(*st, "SELECT count(*) FROM _pt_t1_p0") == 2);
  CHECK(query_int(*st, "SELECT count(*) FROM _pt_t1_p24") == 1);

  storage::destroy(st);

  return;
}

/** Revisit partitions out of order and preserve input order within each. */
static void test_out_of_order_partitions() {
  test_dir_t dir;
  storage *st = nullptr;
  REQUIRE(storage::open(dir.m_path, 7, &st).ok());

  constexpr int64_t width = 7 * UT_HOUR_US;
  const int64_t times[] = {width - 1, 0,         width,  -1, -width + 1,
                           0,         width + 1, -width, 1};
  constexpr uint32_t n = sizeof(times) / sizeof(times[0]);
  ingest_field_t fields[n];
  ingest_point_t points[n];
  for (uint32_t i = 0; i < n; ++i) {
    fields[i] = field_int("id", i);
    points[i] = point(times[i], nullptr, 0, &fields[i], 1);
  }

  test_catalog_t cat;
  storage_write_t w = prepare_catalog_write(cat, "m", points, n);
  CHECK(test_storage_append(*st, 0, &w, 1).ok());
  CHECK(query_int(*st,
                  "SELECT (list(c1 ORDER BY rowid) = [3,4,7])::BIGINT "
                  "FROM _pt_t1_n7") == 1);
  CHECK(query_int(*st,
                  "SELECT (list(c1 ORDER BY rowid) = [0,1,5,8])::BIGINT "
                  "FROM _pt_t1_p0") == 1);
  CHECK(query_int(*st,
                  "SELECT (list(c1 ORDER BY rowid) = [2,6])::BIGINT "
                  "FROM _pt_t1_p7") == 1);
  storage::destroy(st);
}

/** Broken append contracts abort before changing the stored state. */
static void test_append_invariants() {
  test_dir_t dir;
  storage *st = nullptr;
  REQUIRE(storage::open(dir.m_path, 24, &st).ok());

  test_catalog_t cat;
  ingest_field_t f[] = {field_int("v", 1)};

  ingest_point_t p = point(TEST_BASE_TIME_US, nullptr, 0, f, 1);

  storage_write_t w = prepare_catalog_write(cat, "m", &p, 1);

  const auto expect_abort = [&](batch_seq_t base_seq,
                                const storage_write_t *writes, size_t count) {
    const pid_t pid = fork();
    REQUIRE(pid >= 0);
    if (pid == 0) {
      static_cast<void>(test_storage_append(*st, base_seq, writes, count));
      _exit(0);
    }

    int status = 0;
    REQUIRE(waitpid(pid, &status, 0) == pid);
    CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT);

    return;
  };

  expect_abort(1, &w, 1);
  expect_abort(0, &w, 0);

  schema_t schema = *w.m_schema;
  schema.m_name = "other";
  storage_write_t mismatched = w;
  mismatched.m_schema = &schema;
  expect_abort(0, &mismatched, 1);

  CHECK_EQ(query_int(*st, "SELECT flushed_seq FROM _pt_state"), int64_t{0});
  CHECK_EQ(query_int(*st, "SELECT count(*) FROM _pt_tables"), int64_t{0});
  REQUIRE(test_storage_append(*st, 0, &w, 1).ok());

  /* A committed sequence cannot be appended again. */
  expect_abort(0, &w, 1);
  CHECK_EQ(query_int(*st, "SELECT flushed_seq FROM _pt_state"), int64_t{1});
  const auto &partitions =
      st->catalog().m_time_series_tables.at("m").m_partitions;
  REQUIRE(partitions.size() == 1);
  const std::string &partition_name = partitions.begin()->second.m_table_name;
  CHECK_EQ(query_int(*st, "SELECT count(*) FROM " + partition_name),
           int64_t{1});

  storage::destroy(st);

  return;
}

/** Snapshot catalog reads share partition decoding with open, without loading
SQL table names; reopening still performs complete physical catalog
checks. */
static void test_snapshot_catalog() {
  test_dir_t dir;
  storage *st = nullptr;
  CHECK(storage::open(dir.m_path, 24, &st).ok());

  test_catalog_t cat;
  ingest_field_t field = field_int("v", 1);
  ingest_point_t p = point(TEST_BASE_TIME_US, nullptr, 0, &field, 1);
  storage_write_t w = prepare_catalog_write(cat, "m", &p, 1);
  CHECK(test_storage_append(*st, 0, &w, 1).ok());

  pt_duckdb_session session(st->connection());
  CHECK(
      pt_duckdb_exec(session.connection(), "CREATE TABLE user_table (v BIGINT)")
          .ok());
  CHECK(session.begin().ok());

  storage_catalog_t snapshot;
  CHECK(storage_catalog_reader(session.connection(), snapshot).read().ok());
  CHECK(snapshot.m_flushed_seq == 1);
  CHECK(snapshot.m_time_series_tables.size() == 1);
  CHECK(snapshot.m_time_series_tables.at("m").m_partitions.size() == 1);
  CHECK(pt_duckdb_exec(session.connection(), "COMMIT").ok());

  storage::destroy(st);

  CHECK(storage::open(dir.m_path, 24, &st).ok());
  CHECK(query_int(
            *st,
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema = 'main' AND table_name = 'user_table'") == 1);
  CHECK(st->catalog().m_time_series_tables.at("m").m_partitions.size() == 1);

  bool exists = false;
  const std::string user_table = "user_table";
  CHECK(st->sql_table_exists(user_table, exists).ok());
  CHECK(exists);
  const std::string time_series = "m";
  CHECK(st->sql_table_exists(time_series, exists).ok());
  CHECK(!exists);

  storage::destroy(st);

  return;
}

/** An appender constraint failure rolls back every row and catalog change;
the same sequence can be retried after removing the test constraint. */
static void test_appender_failure() {
  db_status_t test_status;

  test_dir_t dir;
  storage *st = nullptr;
  test_status = storage::open(dir.m_path, 24, &st);
  CHECK(test_status.ok());

  test_catalog_t cat;
  ingest_field_t field = field_int("v", 1);
  ingest_point_t point_value = point(TEST_BASE_TIME_US, nullptr, 0, &field, 1);
  storage_write_t first = prepare_catalog_write(cat, "m", &point_value, 1);
  test_status = test_storage_append(*st, 0, &first, 1);
  CHECK(test_status.ok());

  const std::string physical = st->catalog()
                                   .m_time_series_tables.at("m")
                                   .m_partitions.begin()
                                   ->second.m_table_name;
  CHECK(pt_duckdb_exec(
            st->connection(),
            "CREATE UNIQUE INDEX _pt_test_unique ON " + physical + " (c1)")
            .ok());

  storage_write_t next = prepare_catalog_write(cat, "m", &point_value, 1);
  test_status = test_storage_append(*st, 1, &next, 1);
  CHECK(test_status.code() == DB_ERROR);
  CHECK(!test_status.message().empty());
  CHECK(st->catalog().m_flushed_seq == 1);
  CHECK(query_int(*st, "SELECT count(*) FROM " + physical) == 1);

  CHECK(pt_duckdb_exec(st->connection(), "DROP INDEX _pt_test_unique").ok());

  test_status = test_storage_append(*st, 1, &next, 1);
  CHECK(test_status.ok());
  CHECK(st->catalog().m_flushed_seq == 2);
  CHECK(query_int(*st, "SELECT count(*) FROM " + physical) == 2);

  storage::destroy(st);

  test_status = storage::open(dir.m_path, 24, &st);
  CHECK(test_status.ok());
  CHECK(st->catalog().m_flushed_seq == 2);
  CHECK(query_int(*st, "SELECT count(*) FROM " + physical) == 2);

  storage::destroy(st);

  return;
}

/** COMMIT and the best-effort ROLLBACK can both fail. Preserve the first
diagnostic and the unknown-outcome classification. */
static void test_commit_rollback_error() {
  test_dir_t dir;
  storage *st = nullptr;
  CHECK(storage::open(dir.m_path, 24, &st).ok());

  pt_duckdb_session session(st->connection());

  const db_status_t status = session.commit();
  CHECK(status.code() == DB_OUTCOME_UNKNOWN);
  CHECK(status.message().find("commit") != std::string::npos);
  CHECK(status.message().find("rollback:") != std::string::npos);

  const std::string original = status.message();
  CHECK(session.begin().ok());
  CHECK(session.rollback().ok());
  CHECK(status.message() == original);

  storage::destroy(st);

  return;
}

/** An expiry that cannot begin must leave the existing transaction intact. */
static void test_expire_begin_failure() {
  db_status_t test_status;

  test_dir_t dir;
  storage *st = nullptr;
  test_status = storage::open(dir.m_path, 24, &st);
  CHECK(test_status.ok());

  test_catalog_t cat;
  ingest_field_t f = field_int("v", 1);
  ingest_point_t p = point(TEST_BASE_TIME_US, nullptr, 0, &f, 1);
  storage_write_t w = prepare_catalog_write(cat, "m", &p, 1);
  test_status = test_storage_append(*st, 0, &w, 1);
  CHECK(test_status.ok());

  CHECK(pt_duckdb_exec(st->connection(), "BEGIN TRANSACTION").ok());

  test_status = test_storage_expire(*st, ut_utc_day(TEST_BASE_TIME_US) + 1);
  CHECK(test_status.code() == DB_ERROR);
  CHECK(st->catalog().m_time_series_tables.at("m").m_partitions.size() == 1);
  CHECK(test_status.message().find("rollback:") == std::string::npos);
  CHECK(pt_duckdb_exec(st->connection(), "ROLLBACK").ok());

  storage::destroy(st);

  return;
}

/** An expiry failure undoes earlier drops and leaves the catalog unchanged. */
static void test_expire_rollback() {
  for (const bool fail_delete : {false, true}) {
    test_dir_t dir;
    storage *st = nullptr;
    REQUIRE(storage::open(dir.m_path, 24, &st).ok());

    test_catalog_t cat;
    const ingest_field_t field = field_int("v", 1);
    const ingest_point_t points[] = {
        point(TEST_BASE_TIME_US, nullptr, 0, &field, 1),
        point(TEST_BASE_TIME_US + UT_DAY_US, nullptr, 0, &field, 1)};

    const storage_write_t write = prepare_catalog_write(cat, "m", points, 2);
    CHECK(test_storage_append(*st, 0, &write, 1).ok());

    const storage_catalog_t before = st->catalog();
    const std::string first =
        storage_partition_name(1, ut_utc_hour(TEST_BASE_TIME_US));

    const std::string second =
        storage_partition_name(1, ut_utc_hour(TEST_BASE_TIME_US) + 24);

    /* Missing metadata fails after a DROP; a missing second partition fails
    after both the first DROP and its catalog DELETE. */
    const std::string renamed = fail_delete ? "_pt_partitions" : second;
    CHECK(pt_duckdb_exec(st->connection(), "ALTER TABLE " + renamed +
                                               " RENAME TO saved_partition")
              .ok());

    const db_status_t err =
        test_storage_expire(*st, ut_utc_day(TEST_BASE_TIME_US) + 2);
    CHECK(err.code() == DB_ERROR);
    CHECK(err.message().find(renamed) != std::string::npos);
    CHECK(states_equal(before, st->catalog()));
    CHECK(query_int(*st, "SELECT count(*) FROM " + first) == 1);
    CHECK(query_int(*st, std::string("SELECT count(*) FROM ") +
                             (fail_delete ? "saved_partition"
                                          : "_pt_partitions")) == 2);

    /* Restore the deliberately renamed table and retry on the same session. */
    CHECK(pt_duckdb_exec(st->connection(),
                         "ALTER TABLE saved_partition RENAME TO " + renamed)
              .ok());
    CHECK(test_storage_expire(*st, ut_utc_day(TEST_BASE_TIME_US) + 2).ok());
    CHECK(st->catalog().m_time_series_tables.at("m").m_partitions.empty());
    CHECK(query_int(*st, "SELECT count(*) FROM _pt_partitions") == 0);

    storage::destroy(st);
  }

  return;
}

/** A failed rollback retains the operation's diagnostic; a successful one
leaves it intact for the caller. */
static void test_rollback_diagnostic() {
  test_dir_t dir;
  storage *st = nullptr;
  CHECK(storage::open(dir.m_path, 24, &st).ok());

  pt_duckdb_session session(st->connection());

  const db_status_t cause(DB_ERROR, "original failure");
  const db_status_t failed = session.rollback(cause);
  CHECK(failed.code() == DB_OUTCOME_UNKNOWN);
  CHECK(failed.message().find("original failure; rollback:") == 0);

  CHECK(session.begin().ok());

  const db_status_t restored = session.rollback(cause);
  CHECK(restored.code() == DB_ERROR);
  CHECK(restored.message() == "original failure");

  storage::destroy(st);

  return;
}

/** A failed flush rollback reports an unknown outcome; closing discards its
still-open transaction, and reopening reads the committed catalog. */
static void test_flush_rollback_failure() {
  db_status_t test_status;

  test_dir_t dir;
  storage *st = nullptr;
  test_status = storage::open(dir.m_path, 24, &st);
  CHECK(test_status.ok());

  test_catalog_t cat;
  ingest_field_t f = field_int("v", 1);
  ingest_point_t p = point(TEST_BASE_TIME_US, nullptr, 0, &f, 1);
  storage_write_t w = prepare_catalog_write(cat, "m", &p, 1);

  ut_debug_global().arm("storage.append", DB_ERROR);
  ut_debug_global().arm("storage.rollback", DB_ERROR);
  test_status = test_storage_append(*st, 0, &w, 1);
  CHECK(test_status.code() == DB_OUTCOME_UNKNOWN);
  CHECK(test_status.message().find("injected storage.append") !=
        std::string::npos);
  CHECK(test_status.message().find("rollback: injected storage.rollback") !=
        std::string::npos);
  CHECK(st->catalog().m_flushed_seq == 0);

  storage::destroy(st);

  test_status = storage::open(dir.m_path, 24, &st);
  CHECK(test_status.ok());
  CHECK(st->catalog().m_flushed_seq == 0);
  CHECK(st->catalog().m_time_series_tables.empty());

  storage::destroy(st);

  return;
}

/** A flush failing before commit leaves nothing, and the same write succeeds
afterwards. */
static void test_rollback() {
  test_dir_t dir;
  storage *st = nullptr;
  CHECK(storage::open(dir.m_path, 24, &st).ok());

  test_catalog_t cat;
  ingest_field_t f[] = {field_int("v", 1)};

  ingest_point_t p = point(TEST_BASE_TIME_US, nullptr, 0, f, 1);
  storage_write_t w = prepare_catalog_write(cat, "m", &p, 1);

  /* Fails after the table, partition and rows were written. */
  ut_debug_global().arm("storage.append", DB_ERROR);
  CHECK(test_storage_append(*st, 0, &w, 1).code() == DB_ERROR);
  CHECK(st->catalog().m_flushed_seq == 0);

  /* Nothing of it is left: no rows, no partition table, no catalog rows.
  This shows that appender rows belong to the transaction. */
  CHECK(query_int(*st,
                  "SELECT count(*) FROM information_schema.tables "
                  "WHERE table_schema = 'main'") == 4);
  CHECK(query_int(*st, "SELECT count(*) FROM _pt_tables") == 0);

  /* The same write succeeds afterwards. */
  CHECK(test_storage_append(*st, 0, &w, 1).ok());

  storage::destroy(st);

  CHECK(storage::open(dir.m_path, 24, &st).ok());
  CHECK(st->catalog().m_flushed_seq == 1);

  storage::destroy(st);

  return;
}

/** Match the native default and share explicit budgets across connections. */
static void test_memory_budget() {
  duckdb_database native = nullptr;
  duckdb_connection connection = nullptr;
  REQUIRE(duckdb_open(nullptr, &native) == DuckDBSuccess);
  REQUIRE(duckdb_connect(native, &connection) == DuckDBSuccess);
  const uint64_t default_limit = pt_duckdb_memory_limit_bytes(connection);
  duckdb_disconnect(&connection);
  duckdb_close(&native);

  test_dir_t dir;
  const uint64_t limit = (uint64_t{256} << 20) + 123;
  storage *st = nullptr;
  CHECK(storage::open(dir.m_path, 24, &st, PT_DUCKDB_MAX_MEMORY_LIMIT_BYTES + 1)
            .code() == DB_INVALID_ARGUMENT);
  CHECK(st == nullptr);
  CHECK(access(dir.file(STORAGE_FILE_NAME).c_str(), F_OK) != 0);

  REQUIRE(storage::open(dir.m_path, 24, &st).ok());
  CHECK(st->memory_limit_bytes() == default_limit);
  storage::destroy(st);

  REQUIRE(storage::open(dir.m_path, 24, &st, PT_DUCKDB_MAX_MEMORY_LIMIT_BYTES)
              .ok());
  CHECK(st->memory_limit_bytes() == PT_DUCKDB_MAX_MEMORY_LIMIT_BYTES);
  storage::destroy(st);

  CHECK(storage::open(dir.m_path, 24, &st, limit).ok());

  REQUIRE(st != nullptr);

  CHECK(st->memory_limit_bytes() == limit);

  duckdb_connection other = nullptr;
  CHECK(duckdb_connect(st->database(), &other) == DuckDBSuccess);

  for (duckdb_connection conn : {st->connection(), other}) {
    pt_duckdb_rows_t rows;
    CHECK(pt_duckdb_exec(
              conn, "SELECT memory_limit FROM pragma_database_size()", rows)
              .ok());
    CHECK(rows.size() == 1 && rows[0].size() == 1);

    /* Compare connections through the setting too; its display is rounded. */
    CHECK(pt_duckdb_exec(conn, "SELECT current_setting('memory_limit')", rows)
              .ok());
    CHECK(rows.size() == 1 && rows[0][0].m_string == "256.0 MiB");
  }

  duckdb_disconnect(&other);
  storage::destroy(st);
}

/** Default threads match native DuckDB; explicit settings cover every
connection. */
static void test_threads() {
  duckdb_database native = nullptr;
  duckdb_connection connection = nullptr;
  REQUIRE(duckdb_open(nullptr, &native) == DuckDBSuccess);
  REQUIRE(duckdb_connect(native, &connection) == DuckDBSuccess);

  pt_duckdb_rows_t rows;
  CHECK(pt_duckdb_exec(connection, "SELECT current_setting('threads')", rows)
            .ok());
  REQUIRE(rows.size() == 1 && rows[0].size() == 1);

  const int64_t default_threads = rows[0][0].m_integer;
  duckdb_disconnect(&connection);
  duckdb_close(&native);

  test_dir_t dir;
  storage *st = nullptr;
  CHECK(
      storage::open(dir.m_path, 24, &st, 0, PT_DUCKDB_MAX_THREADS + 1).code() ==
      DB_INVALID_ARGUMENT);
  CHECK(st == nullptr);
  CHECK(access(dir.file(STORAGE_FILE_NAME).c_str(), F_OK) != 0);

  for (uint32_t threads : {0, 1, 2}) {
    REQUIRE(storage::open(dir.m_path, 24, &st, 0, threads).ok());

    const int64_t expected = threads == 0 ? default_threads : threads;
    CHECK_EQ(st->threads(), expected);
    CHECK_EQ(query_int(*st, "SELECT current_setting('threads')"), expected);

    REQUIRE(duckdb_connect(st->database(), &connection) == DuckDBSuccess);
    CHECK(pt_duckdb_exec(connection, "SELECT current_setting('threads')", rows)
              .ok());
    CHECK(rows.size() == 1 && rows[0].size() == 1 &&
          rows[0][0].m_integer == expected);
    duckdb_disconnect(&connection);
    storage::destroy(st);
  }
}

/** A flush preserves untouched catalog entries, including other partitions
of a table it writes. */
static void test_catalog_delta() {
  test_dir_t dir;
  storage *st = nullptr;
  REQUIRE(storage::open(dir.m_path, 24, &st).ok());

  test_catalog_t cat;
  ingest_field_t field = field_int("v", 1);
  ingest_point_t p = point(TEST_BASE_TIME_US, nullptr, 0, &field, 1);
  ingest_point_t points[] = {
      p, point(TEST_BASE_TIME_US + UT_DAY_US, nullptr, 0, &field, 1)};
  storage_write_t first[] = {prepare_catalog_write(cat, "a", points, 2),
                             prepare_catalog_write(cat, "b", &p, 1)};
  CHECK(test_storage_append(*st, 0, first, 2).ok());

  const storage_table_t *untouched =
      &st->catalog().m_time_series_tables.at("b");
  const schema_column_t *columns = untouched->m_schema.m_columns.data();
  const int64_t hour = ut_utc_hour(p.m_time_us);
  const storage_partition_t *partition = &untouched->m_partitions.at(hour);
  const auto &updated_partitions =
      st->catalog().m_time_series_tables.at("a").m_partitions;
  const storage_partition_t *later = &updated_partitions.at(hour + 24);
  storage_write_t next = prepare_catalog_write(cat, "a", &p, 1);
  CHECK(test_storage_append(*st, 2, &next, 1).ok());
  CHECK(&st->catalog().m_time_series_tables.at("b") == untouched);
  CHECK(st->catalog().m_time_series_tables.at("b").m_schema.m_columns.data() ==
        columns);
  CHECK(&untouched->m_partitions.at(hour) == partition);
  CHECK(query_int(*st, "SELECT count(*) FROM " + partition->m_table_name) == 1);
  CHECK(updated_partitions.size() == 2);
  CHECK(&updated_partitions.at(hour + 24) == later);
  CHECK(query_int(*st, "SELECT count(*) FROM " + later->m_table_name) == 1);
  CHECK(st->catalog().m_flushed_seq == 3);

  storage::destroy(st);

  return;
}

/** Hour boundaries, including negative timestamps, survive physical checks. */
static void test_hour_partitions() {
  const int64_t h = UT_HOUR_US;

  for (uint32_t span : {1U, 5U, 24U}) {
    test_dir_t dir;
    storage *st = nullptr;
    REQUIRE(storage::open(dir.m_path, span, &st).ok());

    test_catalog_t cat;
    ingest_field_t f = field_int("v", 1);
    const int64_t times[] = {-5 * h - 1, -5 * h, -h - 1, -h,        -1,
                             0,          h - 1,  h,      5 * h - 1, 5 * h};

    std::vector<ingest_point_t> points;
    for (int64_t t : times)
      points.push_back(point(t, nullptr, 0, &f, 1));

    storage_write_t w =
        prepare_catalog_write(cat, "m", points.data(), points.size());
    REQUIRE(test_storage_append(*st, 0, &w, 1).ok());
    CHECK(st->catalog().m_time_series_tables.at("m").initialized());

    uint64_t total = 0;

    for (const auto &[hour, part] :
         st->catalog().m_time_series_tables.at("m").m_partitions) {
      const int64_t first = part.m_start_hour * h;
      const int64_t end = (part.m_start_hour + span) * h;
      uint64_t expected = 0;
      for (int64_t t : times)
        if (t >= first && t < end)
          ++expected;

      const int64_t count =
          query_int(*st, "SELECT count(*) FROM " + part.m_table_name);
      CHECK_EQ(count, static_cast<int64_t>(expected));
      CHECK(query_int(*st, "SELECT count(*) FROM " + part.m_table_name +
                               " WHERE c0 < make_timestamp(" +
                               std::to_string(first) +
                               ") OR c0 >= make_timestamp(" +
                               std::to_string(end) + ")") == 0);
      total += count;
    }

    CHECK_EQ(total, uint64_t{10});

    const storage_catalog_t before = st->catalog();
    storage::destroy(st);
    REQUIRE(storage::open(dir.m_path, 168, &st).ok());
    CHECK_EQ(st->catalog().m_partition_duration_hours, span);
    CHECK(states_equal(before, st->catalog()));
    CHECK(query_int(*st,
                    "SELECT count(*) FROM information_schema.columns "
                    "WHERE table_name = '_pt_partitions'") == 3);
    storage::destroy(st);
  }

  CHECK_EQ(ut_utc_hour(-1), int64_t{-1});
  CHECK_EQ(ut_utc_hour(-h), int64_t{-1});
  CHECK_EQ(ut_utc_hour(-h - 1), int64_t{-2});
  CHECK(storage_partition_name(1, INT64_MIN) == "_pt_t1_n9223372036854775808");
}

/** A declaration is durable; its first append initializes atomically. */
static void test_declared_table() {
  test_dir_t dir;
  storage *st = nullptr;
  REQUIRE(storage::open(dir.m_path, 24, &st).ok());
  test_storage_declare(*st, {{"m", 5}});
  storage::destroy(st);
  REQUIRE(storage::open(dir.m_path, 1, &st).ok());
  CHECK(!st->catalog().m_time_series_tables.at("m").initialized());
  CHECK(st->catalog().m_time_series_tables.at("m").m_schema.m_columns.empty());
  CHECK(st->catalog().m_time_series_tables.at("m").m_partitions.empty());

  test_catalog_t cat;
  ingest_field_t f = field_int("v", 7);
  ingest_point_t points[] = {
      point(TEST_BASE_TIME_US, nullptr, 0, &f, 1),
      point(TEST_BASE_TIME_US + 5 * UT_HOUR_US, nullptr, 0, &f, 1)};

  storage_write_t w = prepare_catalog_write(cat, "m", points, 2);
  const storage_catalog_t before = st->catalog();
  ut_debug_global().arm("storage.append", DB_IO_ERROR);
  CHECK_EQ(test_storage_append(*st, 0, &w, 1).code(), DB_IO_ERROR);
  CHECK(states_equal(before, st->catalog()));
  CHECK(query_int(*st, "SELECT count(*) FROM _pt_columns") == 0);
  REQUIRE(test_storage_append(*st, 0, &w, 1).ok());
  CHECK(st->catalog().m_time_series_tables.at("m").initialized());
  CHECK_EQ(
      st->catalog().m_time_series_tables.at("m").m_partition_duration_hours,
      uint32_t{5});
  CHECK_EQ(st->catalog().m_time_series_tables.at("m").m_partitions.size(),
           size_t{2});
  storage::destroy(st);
  REQUIRE(storage::open(dir.m_path, 168, &st).ok());
  CHECK(st->catalog().m_time_series_tables.at("m").initialized());
  CHECK_EQ(
      st->catalog().m_time_series_tables.at("m").m_partition_duration_hours,
      uint32_t{5});
  storage::destroy(st);
}

/** Expiry uses each table's own end hour, including exact cutoff equality. */
static void test_mixed_span_expiry() {
  test_dir_t dir;
  storage *st = nullptr;
  REQUIRE(storage::open(dir.m_path, 24, &st).ok());
  test_storage_declare(*st, {{"a", 1}, {"b", 5}, {"c", 24}});
  storage::destroy(st);
  REQUIRE(storage::open(dir.m_path, 24, &st).ok());

  test_catalog_t cat;
  ingest_field_t f = field_int("v", 1);
  ingest_point_t points[] = {point(0, nullptr, 0, &f, 1),
                             point(UT_HOUR_US, nullptr, 0, &f, 1)};

  batch_seq_t base_seq = 0;

  for (const char *name : {"a", "b", "c"}) {
    storage_write_t w = prepare_catalog_write(cat, name, points, 2);
    REQUIRE(test_storage_append(*st, base_seq, &w, 1).ok());
    ++base_seq;
  }

  {
    const auto flush = storage_test_access::lock_flush(*st);
    std::vector<storage_partition_key_t> expired_partitions;
    storage_test_access::collect_expired_partitions(*st, (0 + 1) * UT_HOUR_US,
                                                    1, expired_partitions);
    CHECK(expired_partitions.empty());
    storage_test_access::collect_expired_partitions(*st, (1 + 1) * UT_HOUR_US,
                                                    1, expired_partitions);
    REQUIRE(expired_partitions.size() == 1);
    CHECK(expired_partitions[0] == storage_partition_key_t(1, 0));

    REQUIRE(
        storage_test_access::expire_partitions(*st, expired_partitions).ok());
    storage_test_access::collect_expired_partitions(*st, (5 + 1) * UT_HOUR_US,
                                                    1, expired_partitions);
    CHECK_EQ(expired_partitions.size(), size_t{2});
    REQUIRE(
        storage_test_access::expire_partitions(*st, expired_partitions).ok());
    CHECK(st->catalog().m_time_series_tables.at("a").m_partitions.empty());
    CHECK(st->catalog().m_time_series_tables.at("b").m_partitions.empty());
    const auto &remaining =
        st->catalog().m_time_series_tables.at("c").m_partitions;
    CHECK_EQ(remaining.size(), size_t{1});
    CHECK(remaining.count(0) == 1);
    CHECK_EQ(query_int(*st, "SELECT count(*) FROM _pt_t3_p0"), int64_t{2});
    storage_test_access::collect_expired_partitions(*st, (24 + 1) * UT_HOUR_US,
                                                    1, expired_partitions);
    REQUIRE(
        storage_test_access::expire_partitions(*st, expired_partitions).ok());
    CHECK(remaining.empty());
  }
  storage::destroy(st);
  REQUIRE(storage::open(dir.m_path, 24, &st).ok());
  CHECK_EQ(st->catalog().m_time_series_tables.size(), size_t{3});
  for (const auto &[name, table] : st->catalog().m_time_series_tables) {
    CHECK(table.m_partitions.empty());
  }
  storage::destroy(st);
}

/** A partition must accept a value for each column in its logical schema. */
static void test_partition_column_layout() {
  for (const char *sql : {
           "ALTER TABLE _pt_t1_p0 ALTER c1 SET NOT NULL",
           "CREATE OR REPLACE TABLE _pt_t1_p0 (c0 TIMESTAMP, "
           "c1 BIGINT GENERATED ALWAYS AS (1), "
           "CHECK (c0 >= TIMESTAMP '1970-01-01' AND "
           "c0 < TIMESTAMP '1970-01-02')); "
           "INSERT INTO _pt_t1_p0 (c0) VALUES "
           "(TIMESTAMP '1970-01-01')",
       }) {
    test_dir_t dir;
    storage *st = nullptr;
    REQUIRE(storage::open(dir.m_path, 24, &st).ok());

    test_catalog_t cat;
    ingest_field_t f = field_int("v", 1);
    ingest_point_t p = point(0, nullptr, 0, &f, 1);
    storage_write_t w = prepare_catalog_write(cat, "m", &p, 1);
    REQUIRE(test_storage_append(*st, 0, &w, 1).ok());
    REQUIRE(pt_duckdb_exec(st->connection(), sql).ok());
    storage::destroy(st);

    CHECK_EQ(storage::open(dir.m_path, 24, &st).code(), DB_CORRUPTION);
    CHECK(st == nullptr);
    storage::destroy(st);
  }
}

/** Reject missing schemas, invalid durations and untrusted partition keys. */
static void test_hour_catalog_corruption() {
  for (const char *sql :
       {"DELETE FROM _pt_columns",
        "UPDATE _pt_tables SET partition_duration_hours = 0",
        "UPDATE _pt_tables SET partition_duration_hours = 4294967295",
        "UPDATE _pt_partitions SET n_cols = 4294967295",
        "UPDATE _pt_partitions SET start_hour = -9223372036854775808",
        "UPDATE _pt_partitions SET start_hour = 9223372036854775807",
        "UPDATE _pt_partitions SET start_hour = start_hour + 1"}) {
    test_dir_t dir;
    storage *st = nullptr;
    REQUIRE(storage::open(dir.m_path, 5, &st).ok());

    test_catalog_t cat;
    ingest_field_t f = field_int("v", 1);
    ingest_point_t p = point(TEST_BASE_TIME_US, nullptr, 0, &f, 1);
    storage_write_t w = prepare_catalog_write(cat, "m", &p, 1);
    REQUIRE(test_storage_append(*st, 0, &w, 1).ok());
    REQUIRE(pt_duckdb_exec(st->connection(), sql).ok());
    storage::destroy(st);
    CHECK_EQ(storage::open(dir.m_path, 5, &st).code(), DB_CORRUPTION);
    CHECK(st == nullptr);
  }
}

/** Run storage metadata, append, recovery and failure tests. */
int main(int argc, char **argv) {
  static const test_case_t cases[] = {
      {"open_new", test_open_new},
      {"hour_partitions", test_hour_partitions},
      {"mixed_span_expiry", test_mixed_span_expiry},
      {"declared_table", test_declared_table},
      {"hour_catalog_corruption", test_hour_catalog_corruption},
      {"partition_column_layout", test_partition_column_layout},
      {"catalog_delta", test_catalog_delta},
      {"open_foreign_database", test_open_foreign_database},
      {"foreign_catalog_objects", test_foreign_catalog_objects},
      {"catalog_with_current_database_macro",
       test_catalog_with_current_database_macro},
      {"missing_catalog_state", test_missing_catalog_state},
      {"duckdb_ownership", test_duckdb_ownership},
      {"memory_budget", test_memory_budget},
      {"threads", test_threads},
      {"pt_duckdb_exec", test_pt_duckdb_exec},
      {"pt_duckdb_query_integer", test_pt_duckdb_query_integer},

      {"unknown_format", test_unknown_format},
      {"newer_format_layout", test_newer_format_layout},
      {"catalog_column_types", test_catalog_column_types},
      {"catalog_column_nullability", test_catalog_column_nullability},
      {"catalog_generated_column", test_catalog_generated_column},
      {"zero_table_id", test_zero_table_id},
      {"invalid_stored_schemas", test_invalid_stored_schemas},
      {"table_id_exhaustion", test_table_id_exhaustion},

      {"flush_and_reload", test_flush_and_reload},
      {"day_partitions", test_day_partitions},
      {"out_of_order_partitions", test_out_of_order_partitions},
      {"append_invariants", test_append_invariants},
      {"snapshot_catalog", test_snapshot_catalog},

      {"appender_failure", test_appender_failure},
      {"commit_rollback_error", test_commit_rollback_error},

      {"expire_begin_failure", test_expire_begin_failure},
      {"expire_rollback", test_expire_rollback},

      {"rollback_diagnostic", test_rollback_diagnostic},
      {"flush_rollback_failure", test_flush_rollback_failure},
      {"rollback", test_rollback},
  };

  return (test_main("storage-t", argc, argv, cases));
}
