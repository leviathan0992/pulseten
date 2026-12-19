/*-------------------------------------------------------------------------
 *
 * Copyright (c) 2026, The PulseTen Authors
 * SPDX-License-Identifier: Apache-2.0
 *
 * storage.cc
 *    Durable storage, the table directory, WAL recovery, write publication
 *    and query snapshots.
 *
 *-------------------------------------------------------------------------
 */

#include "storage.h"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <initializer_list>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <system_error>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include <duckdb.h>
#include <duckdb_static_extension.h>

#include "db_batch.h"
#include "db_schema.h"
#include "ingest.h"
#include "os_file.h"
#include "pt_duckdb.h"
#include "query.h"
#include "ut.h"
#include "ut_debug.h"
#include "wal.h"

/* ================= File format and partition naming ================= */

/** First UTC hour a row may have. */
#define STORAGE_MIN_HOUR (INGEST_MIN_TIME_US / UT_HOUR_US)

/** First UTC hour after the last one a row may have. */
#define STORAGE_END_HOUR (INGEST_MAX_TIME_US / UT_HOUR_US)

static_assert(INGEST_MIN_TIME_US % UT_HOUR_US == 0 &&
              INGEST_MAX_TIME_US % UT_HOUR_US == 0);

/** Statements that create the internal tables of a new file. A change here
must be made in storage_catalog_tables too. */
static const char *storage_create_sql[] = {
    "CREATE TABLE _pt_state ("
    "  singleton INTEGER PRIMARY KEY CHECK (singleton = 1),"
    "  format UINTEGER NOT NULL,"
    "  flushed_seq UBIGINT NOT NULL,"
    "  next_table_id UBIGINT NOT NULL,"
    "  partition_duration_hours UINTEGER NOT NULL,"
    "  wal_id UBIGINT NOT NULL CHECK (wal_id > 0))",

    "CREATE TABLE _pt_tables ("
    "  table_id UBIGINT PRIMARY KEY,"
    "  name VARCHAR NOT NULL UNIQUE,"
    "  partition_duration_hours UINTEGER NOT NULL,"
    "  retention_hours UINTEGER)",

    "CREATE TABLE _pt_columns ("
    "  table_id UBIGINT NOT NULL,"
    "  col_id UINTEGER NOT NULL,"
    "  name VARCHAR NOT NULL,"
    "  kind UTINYINT NOT NULL,"
    "  type UTINYINT NOT NULL,"
    "  PRIMARY KEY (table_id, col_id))",

    "CREATE TABLE _pt_partitions ("
    "  table_id UBIGINT NOT NULL,"
    "  start_hour BIGINT NOT NULL,"
    "  n_cols UINTEGER NOT NULL,"
    "  PRIMARY KEY (table_id, start_hour))",
};

/** Build a physical partition name from its table id and first UTC hour. */
std::string storage_partition_name(uint64_t table_id, int64_t start_hour) {
  std::string name = "_pt_t" + std::to_string(table_id) + "_";

  if (start_hour < 0) {
    return (name + "n" +
            std::to_string(uint64_t{0} - static_cast<uint64_t>(start_hour)));
  }

  return (name + "p" + std::to_string(start_hour));
}

/** Divide by a positive width, rounding down even for times before 1970. */
static int64_t storage_floor_div(int64_t value, int64_t width) {
  ut_ad(width > 0);

  return (value / width - (value % width < 0));
}

/** Align a UTC hour to the start of its partition. */
int64_t storage_partition_start_hour(int64_t hour,
                                     uint32_t partition_duration_hours) {
  return (storage_floor_div(hour, partition_duration_hours) *
          partition_duration_hours);
}

/** Recognize a partition name that the storage writer could have generated. */
static bool storage_is_partition_name(const std::string &name) {
  if (!name.starts_with("_pt_t")) {
    return (false);
  }

  const char *end = name.data() + name.size();
  uint64_t id = 0;
  const auto [sep, id_err] = std::from_chars(name.data() + 5, end, id);
  if (id_err != std::errc{} || id == 0 || id == UINT64_MAX || end - sep < 3 ||
      sep[0] != '_' || (sep[1] != 'p' && sep[1] != 'n')) {
    return (false);
  }

  int64_t hour = 0;
  const auto [last, hour_err] = std::from_chars(sep + 2, end, hour);
  if (hour_err != std::errc{} || last != end || hour < 0) {
    return (false);
  }

  if (sep[1] == 'n') {
    hour = -hour;
  }

  if (hour <= STORAGE_MIN_HOUR - STORAGE_MAX_PARTITION_HOURS ||
      hour >= STORAGE_END_HOUR || name != storage_partition_name(id, hour)) {
    return (false);
  }

  /* A partition starting before the first valid hour must contain it. */
  if (hour < STORAGE_MIN_HOUR) {
    for (uint32_t duration = 1; duration <= STORAGE_MAX_PARTITION_HOURS;
         ++duration) {
      if (storage_partition_start_hour(STORAGE_MIN_HOUR, duration) == hour) {
        return (true);
      }
    }

    return (false);
  }

  return (true);
}

/** Create the internal tables in a new, empty file.
@param[in]  partition_duration_hours  number of UTC hours covered by one
partition
@return DB_SUCCESS, a random-identity or SQL error, or DB_OUTCOME_UNKNOWN
  after an uncertain commit */
db_status_t storage::create_catalog(uint32_t partition_duration_hours) {
  uint64_t wal_id = 0;
  if (const db_status_t err = os_generate_uid(wal_id); !err.ok()) {
    return (err);
  }

  /* Create all internal tables and the initial state in one transaction. */
  if (const db_status_t err = m_session.begin(); !err.ok()) {
    return (err);
  }

  for (size_t i = 0; i < sizeof(storage_create_sql) / sizeof(char *); ++i) {
    if (const db_status_t err =
            pt_duckdb_exec(m_session.connection(), storage_create_sql[i]);
        !err.ok()) {
      return (m_session.rollback(err));
    }
  }

  /* Initialize the storage format, partition duration and WAL identity.
  No writes are flushed yet, and table ids start at 1. */
  if (const db_status_t err = pt_duckdb_exec(
          m_session.connection(), "INSERT INTO _pt_state VALUES (1, " +
                                      std::to_string(STORAGE_FORMAT_VERSION) +
                                      ", 0, 1, " +
                                      std::to_string(partition_duration_hours) +
                                      ", " + std::to_string(wal_id) + ")");
      !err.ok()) {
    return (m_session.rollback(err));
  }

  return (m_session.commit());
}

/* ================== Catalog reading and validation ================== */

/** Describe inconsistent persistent metadata.
@return DB_CORRUPTION */
static db_status_t storage_corruption(const std::string &why) {
  return (db_status_t(DB_CORRUPTION, "storage file is inconsistent: " + why));
}

/** Read and validate the single row in _pt_state.
@return DB_SUCCESS, a DuckDB query error, or DB_CORRUPTION */
db_status_t storage_catalog_reader::read_state() {
  pt_duckdb_rows_t rows;

  if (const db_status_t err =
          pt_duckdb_exec(m_connection,
                         "SELECT format, flushed_seq, next_table_id, "
                         "partition_duration_hours, wal_id FROM _pt_state",
                         rows);
      !err.ok()) {
    return (err);
  }

  if (rows.size() != 1) {
    return (storage_corruption("bad _pt_state"));
  }

  for (const pt_duckdb_cell_t &cell : rows[0]) {
    if (cell.m_kind != pt_duckdb_cell_t::kind_t::INTEGER) {
      return (storage_corruption("bad _pt_state"));
    }
  }

  const int64_t format = rows[0][0].m_integer;
  const int64_t flushed_seq = rows[0][1].m_integer;
  const int64_t next_table_id = rows[0][2].m_integer;
  const int64_t partition_duration_hours = rows[0][3].m_integer;
  const int64_t wal_id = rows[0][4].m_integer;

  if (format != STORAGE_FORMAT_VERSION || partition_duration_hours < 1 ||
      partition_duration_hours > STORAGE_MAX_PARTITION_HOURS || wal_id == 0 ||
      next_table_id == 0) {
    return (storage_corruption("bad _pt_state"));
  }

  m_catalog->m_wal_id = static_cast<uint64_t>(wal_id);
  m_catalog->m_flushed_seq = static_cast<batch_seq_t>(flushed_seq);
  m_catalog->m_next_table_id = static_cast<uint64_t>(next_table_id);
  m_catalog->m_partition_duration_hours =
      static_cast<uint32_t>(partition_duration_hours);

  return (DB_SUCCESS);
}

/** Load _pt_tables and index the catalog entries by table id.
REQUIRES: m_catalog->m_next_table_id is loaded.
@return DB_SUCCESS, a DuckDB query error, or DB_CORRUPTION */
db_status_t storage_catalog_reader::read_table_rows(table_index_t &tables) {
  pt_duckdb_rows_t rows;

  if (const db_status_t err = pt_duckdb_exec(
          m_connection,
          "SELECT table_id, name, partition_duration_hours, retention_hours "
          "FROM _pt_tables",
          rows);
      !err.ok()) {
    return (err);
  }

  for (size_t i = 0; i < rows.size(); ++i) {
    /* Retention is the only nullable column. */
    if (rows[i][0].m_kind != pt_duckdb_cell_t::kind_t::INTEGER ||
        rows[i][1].m_kind != pt_duckdb_cell_t::kind_t::STRING ||
        rows[i][2].m_kind != pt_duckdb_cell_t::kind_t::INTEGER ||
        rows[i][3].m_kind == pt_duckdb_cell_t::kind_t::STRING) {
      return (storage_corruption("bad _pt_tables row"));
    }

    const uint64_t id = static_cast<uint64_t>(rows[i][0].m_integer);

    if (id == 0 || id >= m_catalog->m_next_table_id) {
      return (storage_corruption("table id out of range"));
    }

    const std::string &stored = rows[i][1].m_string;

    std::string name;
    if (!schema_normalize_table_name(stored.data(), stored.size(), name).ok() ||
        name != stored) {
      return (storage_corruption("bad table name"));
    }

    const int64_t duration = rows[i][2].m_integer;
    if (duration < 1 || duration > STORAGE_MAX_PARTITION_HOURS) {
      return (storage_corruption("bad partition duration of table " + name));
    }

    storage_table_t table;
    table.m_table_id = id;
    table.m_partition_duration_hours = static_cast<uint32_t>(duration);
    if (rows[i][3].m_kind == pt_duckdb_cell_t::kind_t::INTEGER) {
      const int64_t retention = rows[i][3].m_integer;
      if (retention < 0 || retention > STORAGE_MAX_RETENTION_HOURS) {
        return (storage_corruption("bad retention of table " + name));
      }

      table.m_retention_hours = static_cast<uint32_t>(retention);
    }

    table.m_schema.m_name = name;
    const auto [entry, inserted] =
        m_catalog->m_time_series_tables.emplace(name, std::move(table));
    if (!inserted || !tables.emplace(id, &entry->second).second) {
      return (storage_corruption("duplicate table " + name));
    }
  }

  return (DB_SUCCESS);
}

/** Load the rows of _pt_columns into each table's schema.
@return DB_SUCCESS, a DuckDB query error, or DB_CORRUPTION */
db_status_t storage_catalog_reader::read_columns(const table_index_t &tables) {
  pt_duckdb_rows_t rows;

  if (const db_status_t err =
          pt_duckdb_exec(m_connection,
                         "SELECT table_id, col_id, name, kind, type "
                         "FROM _pt_columns ORDER BY table_id, col_id",
                         rows);
      !err.ok()) {
    return (err);
  }

  for (std::vector<pt_duckdb_cell_t> &row : rows) {
    const uint64_t table_id = static_cast<uint64_t>(row[0].m_integer);
    const int64_t column_type = row[3].m_integer;
    const int64_t type = row[4].m_integer;
    if (column_type > static_cast<int64_t>(column_type_t::FIELD) ||
        type < static_cast<int64_t>(data_type_t::BOOLEAN) ||
        type > static_cast<int64_t>(data_type_t::VARCHAR)) {
      return (storage_corruption("bad column kind or type"));
    }

    const auto table = tables.find(table_id);
    if (table == tables.end()) {
      return (storage_corruption("columns refer to an unknown table"));
    }

    schema_column_t column;
    column.m_id = static_cast<uint32_t>(row[1].m_integer);
    column.m_name = std::move(row[2].m_string);
    column.m_column_type = static_cast<column_type_t>(column_type);
    column.m_data_type = static_cast<data_type_t>(type);
    table->second->m_schema.m_columns.push_back(std::move(column));
  }

  return (DB_SUCCESS);
}

/** Load logical table metadata using the already validated storage state.
@return DB_SUCCESS, a DuckDB query error, or DB_CORRUPTION if stored metadata
  is inconsistent */
db_status_t storage_catalog_reader::read_tables(table_index_t &tables) {
  if (const db_status_t err = read_table_rows(tables); !err.ok()) {
    return (err);
  }

  if (const db_status_t err = read_columns(tables); !err.ok()) {
    return (err);
  }

  for (const auto &[id, table] : tables) {
    /* A declared table has no columns until its first write. */
    if (table->initialized() &&
        !schema_validate_columns(table->m_schema.m_columns)) {
      return (
          storage_corruption("bad columns of table " + table->m_schema.m_name));
    }
  }

  return (DB_SUCCESS);
}

/** One physical column, in the order reported by DuckDB. */
struct storage_physical_column_t {
  /** Physical column name. */
  std::string m_name;

  /** Canonical SQL type reported by DuckDB. */
  std::string m_data_type;

  /** One-based position in the physical table. */
  int64_t m_position{0};

  /** Whether the column accepts NULL. */
  bool m_nullable{false};

  /** Whether DuckDB computes the value from a generation expression. */
  bool m_generated{false};

  /** Partition appends supply a value for each column c0, c1, ... in order. */
  bool matches_partition_slot(size_t index) const {
    std::string name = "c";
    name += std::to_string(index);

    return (m_nullable && !m_generated &&
            m_position == static_cast<int64_t>(index) + 1 && m_name == name);
  }
};

/** Read physical columns in table order from the current database. */
static db_status_t storage_read_physical_columns(
    duckdb_connection conn, storage_physical_columns_t &phys_cols) {
  ut_a(phys_cols.empty());

  pt_duckdb_rows_t rows;

  if (const db_status_t err =
          pt_duckdb_exec(conn,
                         "SELECT table_name, column_name, data_type, "
                         "column_index, is_nullable, is_generated "
                         "FROM system.main.duckdb_columns() "
                         "WHERE database_name = system.main.current_database() "
                         "AND schema_name = 'main' AND NOT internal "
                         "ORDER BY table_name, column_index",
                         rows);
      !err.ok()) {
    return (err);
  }

  for (size_t i = 0; i < rows.size(); ++i) {
    storage_physical_column_t col;

    col.m_name = rows[i][1].m_string;
    col.m_data_type = rows[i][2].m_string;
    col.m_position = rows[i][3].m_integer;
    col.m_nullable = rows[i][4].m_integer != 0;
    col.m_generated = rows[i][5].m_integer != 0;
    phys_cols[rows[i][0].m_string].push_back(col);
  }

  return (DB_SUCCESS);
}

/** The column layout used by positional INSERTs into one catalog table. */
struct storage_catalog_table_def_t {
  /** Expected definition of one catalog column. */
  struct column_t {
    /** Column name in the catalog DDL. */
    const char *m_name;

    /** Canonical SQL type reported by DuckDB. */
    const char *m_data_type;

    /** Whether the column may store NULL. */
    bool m_nullable{false};
  };

  /** Internal table name. */
  const char *m_name;

  /** Columns in the order required by positional INSERTs. */
  std::initializer_list<column_t> m_columns;

  /** Check this table against the physical column definitions. */
  db_status_t validate(const storage_physical_columns_t &phys_cols) const;
};

/** Catalog table definitions used for both recognition and validation. */
static constexpr storage_catalog_table_def_t storage_catalog_tables[] = {
    {"_pt_state",
     {{"singleton", "INTEGER"},
      {"format", "UINTEGER"},
      {"flushed_seq", "UBIGINT"},
      {"next_table_id", "UBIGINT"},
      {"partition_duration_hours", "UINTEGER"},
      {"wal_id", "UBIGINT"}}},
    {"_pt_tables",
     {{"table_id", "UBIGINT"},
      {"name", "VARCHAR"},
      {"partition_duration_hours", "UINTEGER"},
      {"retention_hours", "UINTEGER", true}}},
    {"_pt_columns",
     {{"table_id", "UBIGINT"},
      {"col_id", "UINTEGER"},
      {"name", "VARCHAR"},
      {"kind", "UTINYINT"},
      {"type", "UTINYINT"}}},
    {"_pt_partitions",
     {{"table_id", "UBIGINT"},
      {"start_hour", "BIGINT"},
      {"n_cols", "UINTEGER"}}},
};

/** Check this table's column names, types, nullability and generation.
@return DB_SUCCESS or DB_CORRUPTION */
db_status_t storage_catalog_table_def_t::validate(
    const storage_physical_columns_t &phys_cols) const {
  const auto table = phys_cols.find(m_name);
  if (table == phys_cols.end() || table->second.size() != m_columns.size()) {
    return (storage_corruption(std::string("unexpected columns in ") + m_name));
  }

  auto actual = table->second.begin();
  for (const auto &[column, type, nullable] : m_columns) {
    if (actual->m_name != column || actual->m_data_type != type) {
      return (storage_corruption(std::string("expected ") + m_name + "." +
                                 column + " to be " + type));
    }
    if (actual->m_nullable != nullable) {
      return (storage_corruption(
          std::string("expected ") + m_name + "." + column +
          (nullable ? " to allow NULL" : " to be NOT NULL")));
    }
    if (actual->m_generated) {
      return (storage_corruption(std::string("unexpected generated column ") +
                                 m_name + "." + column));
    }
    ++actual;
  }

  return (DB_SUCCESS);
}

/** Check whether _pt_state begins with singleton and format. Every format
keeps these two columns first, so the version can be read before the rest of
the catalog layout is known. */
static bool storage_has_format_prefix(
    const storage_physical_columns_t &phys_cols) {
  const storage_catalog_table_def_t &state = storage_catalog_tables[0];
  const auto table = phys_cols.find(state.m_name);
  if (table == phys_cols.end() || table->second.size() < 2) {
    return (false);
  }

  const auto *expected = state.m_columns.begin();
  for (size_t i = 0; i < 2; ++i) {
    if (table->second[i].m_name != expected[i].m_name ||
        table->second[i].m_data_type != expected[i].m_data_type) {
      return (false);
    }
  }

  return (true);
}

/** Check the physical columns against the logical schema prefix.
@param[in]  schema  newest logical schema; columns only ever append
@return true if all columns are writable and match the expected schema prefix */
static bool storage_partition_matches_schema(
    const std::vector<storage_physical_column_t> &cols, const schema_t &schema,
    uint32_t n_cols) {
  if (cols.size() != n_cols) {
    return (false);
  }

  for (size_t c = 0; c < cols.size(); ++c) {
    const char *type = schema_data_type_name(schema.m_columns[c].m_data_type);
    if (!cols[c].matches_partition_slot(c) || cols[c].m_data_type != type) {
      return (false);
    }
  }

  return (true);
}

/** Recognize a surviving partition when its logical schema has been lost. */
static bool storage_has_partition_layout(
    const std::vector<storage_physical_column_t> &cols) {
  /* Every accepted point has a timestamp and at least one field. */
  if (cols.size() < 2 || cols.size() > SCHEMA_MAX_COLUMNS ||
      cols.front().m_data_type != "TIMESTAMP") {
    return (false);
  }

  for (size_t i = 0; i < cols.size(); ++i) {
    const auto &col = cols[i];
    if (!col.matches_partition_slot(i)) {
      return (false);
    }
    if (i != 0 && col.m_data_type != "BOOLEAN" && col.m_data_type != "BIGINT" &&
        col.m_data_type != "DOUBLE" && col.m_data_type != "VARCHAR") {
      return (false);
    }
  }

  return (true);
}

/** Persistent SQL tables and views in the current database's main schema. */
static constexpr char storage_sql_objects[] =
    "(SELECT table_name, true AS is_table FROM system.main.duckdb_tables() "
    " WHERE database_name = system.main.current_database() "
    " AND schema_name = 'main' AND NOT internal AND NOT temporary "
    " UNION ALL SELECT view_name, false FROM system.main.duckdb_views() "
    " WHERE database_name = system.main.current_database() "
    " AND schema_name = 'main' AND NOT internal AND NOT temporary) AS objects";

/** Check SQL tables while rejecting unknown internal objects and
name collisions with time-series tables.
@return DB_SUCCESS, a query error, or DB_CORRUPTION */
db_status_t storage::validate_catalog_tables() {
  std::set<std::string> internal;
  for (const auto &def : storage_catalog_tables) {
    internal.insert(def.m_name);
  }

  for (const auto &[name, table] : m_catalog.m_time_series_tables) {
    for (const auto &[hour, partition] : table.m_partitions) {
      internal.insert(partition.m_table_name);
    }
  }

  pt_duckdb_rows_t rows;
  if (const db_status_t err =
          pt_duckdb_exec(m_session.connection(),
                         std::string("SELECT table_name, is_table FROM ") +
                             storage_sql_objects,
                         rows);
      !err.ok()) {
    return (err);
  }

  for (std::vector<pt_duckdb_cell_t> &row : rows) {
    std::string &name = row[0].m_string;
    ut_ascii_lower(name);
    const bool known = internal.erase(name) != 0;

    if (known) {
      if (row[1].m_integer == 0) {
        return (storage_corruption("unexpected object " + name));
      }

      continue;
    }

    if (name.compare(0, strlen(SCHEMA_RESERVED_PREFIX),
                     SCHEMA_RESERVED_PREFIX) == 0) {
      return (storage_corruption("unexpected table " + name));
    }

    if (m_catalog.m_time_series_tables.count(name) != 0) {
      return (storage_corruption("unexpected table " + name));
    }
  }

  if (!internal.empty()) {
    return (storage_corruption("missing internal table " + *internal.begin()));
  }

  return (DB_SUCCESS);
}

/** Read SQL table names once for recovery conflict checks. */
db_status_t storage::read_sql_tables(std::set<std::string> &names) {
  ut_a(names.empty());
  pt_duckdb_rows_t rows;
  if (const db_status_t err = pt_duckdb_exec(
          m_session.connection(),
          std::string("SELECT table_name FROM ") + storage_sql_objects, rows);
      !err.ok()) {
    return (err);
  }

  for (std::vector<pt_duckdb_cell_t> &row : rows) {
    std::string &name = row[0].m_string;
    ut_ascii_lower(name);
    if (name.compare(0, strlen(SCHEMA_RESERVED_PREFIX),
                     SCHEMA_RESERVED_PREFIX) == 0) {
      continue;
    }

    names.insert(name);
  }

  return (DB_SUCCESS);
}

/** Resolve a SQL table name against the current DuckDB catalog. */
db_status_t storage::sql_table_exists(const std::string &name, bool &exists) {
  exists = false;

  duckdb_connection conn = nullptr;
  if (duckdb_connect(m_duckdb, &conn) != DuckDBSuccess) {
    return (db_status_t(DB_ERROR, "cannot connect to DuckDB"));
  }

  int64_t found = 0;
  const db_status_t err = pt_duckdb_query_integer(
      conn,
      std::string("SELECT EXISTS (SELECT 1 FROM ") + storage_sql_objects +
          " WHERE system.main.translate(table_name, "
          "'ABCDEFGHIJKLMNOPQRSTUVWXYZ', "
          "'abcdefghijklmnopqrstuvwxyz') = " +
          pt_duckdb_literal(name) + ")",
      found);

  duckdb_disconnect(&conn);
  if (!err.ok()) {
    return (err);
  }

  exists = found != 0;

  return (DB_SUCCESS);
}

/** Read partition metadata and check logical names, ranges and schemas.
@return DB_SUCCESS, a query error, or DB_CORRUPTION */
db_status_t storage_catalog_reader::read_partitions(
    const table_index_t &tables) {
  pt_duckdb_rows_t rows;
  if (const db_status_t err = pt_duckdb_exec(
          m_connection,
          "SELECT table_id, start_hour, n_cols FROM _pt_partitions", rows);
      !err.ok()) {
    return (err);
  }

  for (size_t i = 0; i < rows.size(); ++i) {
    storage_partition_t p;
    const uint64_t table_id = static_cast<uint64_t>(rows[i][0].m_integer);
    p.m_start_hour = rows[i][1].m_integer;
    p.m_table_name = storage_partition_name(table_id, p.m_start_hour);
    const int64_t n_cols = rows[i][2].m_integer;
    const auto owner = tables.find(table_id);
    if (owner == tables.end()) {
      return (storage_corruption("partition refers to an unknown table"));
    }

    storage_table_t &table = *owner->second;
    const int64_t duration = table.m_partition_duration_hours;
    p.m_column_count = static_cast<uint32_t>(n_cols);

    /* Check overlap without adding to an untrusted hour. Modulo checks
    alignment without rounding outside the int64_t range. */
    const bool hour_ok = p.m_start_hour > STORAGE_MIN_HOUR - duration &&
                         p.m_start_hour < STORAGE_END_HOUR &&
                         p.m_start_hour % duration == 0;

    if (!table.initialized() || !hour_ok || n_cols <= 0 ||
        n_cols > SCHEMA_MAX_COLUMNS ||
        p.m_column_count > table.m_schema.m_columns.size()) {
      return (storage_corruption("bad partition " + p.m_table_name));
    }

    table.m_partitions.insert_or_assign(p.m_start_hour, std::move(p));
  }

  return (DB_SUCCESS);
}

#ifdef PT_TESTING
/** Read only the internal metadata using an already active query
transaction. */
db_status_t storage_catalog_reader::read() {
  *m_catalog = storage_catalog_t();
  if (const db_status_t err = read_state(); !err.ok()) {
    return (err);
  }

  table_index_t tables;
  if (const db_status_t err = read_tables(tables); !err.ok()) {
    return (err);
  }

  return (read_partitions(tables));
}
#endif

/** Load the catalog from the internal tables and check it against the
physical tables. The format version is checked first, then the catalog's own
column definitions, before any other row is read.
@return DB_SUCCESS, DB_CORRUPTION or DB_ERROR */
db_status_t storage::load_catalog(const storage_physical_columns_t &phys_cols) {
  m_catalog = storage_catalog_t();

  /* Another format may lay out its catalog differently. A failed read is left
  to the layout checks and read_state(), which report it more precisely. */
  int64_t format = 0;
  if (storage_has_format_prefix(phys_cols) &&
      pt_duckdb_query_integer(m_session.connection(),
                              "SELECT format FROM _pt_state", format)
          .ok() &&
      format != STORAGE_FORMAT_VERSION) {
    return (storage_corruption("unsupported format " + std::to_string(format)));
  }

  for (const auto &def : storage_catalog_tables) {
    if (const db_status_t err = def.validate(phys_cols); !err.ok()) {
      return (err);
    }
  }

  storage_catalog_reader reader(m_session.connection(), m_catalog);
  if (const db_status_t err = reader.read_state(); !err.ok()) {
    return (err);
  }

  storage_catalog_reader::table_index_t tables;
  if (const db_status_t err = reader.read_tables(tables); !err.ok()) {
    return (err);
  }

  if (const db_status_t err = reader.read_partitions(tables); !err.ok()) {
    return (err);
  }

  for (const auto &[name, table] : m_catalog.m_time_series_tables) {
    for (const auto &[hour, p] : table.m_partitions) {
      /* An old partition keeps a prefix of its table's newest schema. */
      const auto columns = phys_cols.find(p.m_table_name);
      if (columns == phys_cols.end() ||
          !storage_partition_matches_schema(columns->second, table.m_schema,
                                            p.m_column_count)) {
        return (storage_corruption("partition table " + p.m_table_name +
                                   " is missing or has the wrong columns"));
      }
    }
  }

  return (validate_catalog_tables());
}

/* ===================== Opening and maintenance ====================== */

/** Fill the descriptor of DuckDB's built-in function extension, linked
statically from its archive.
@return 0 if the extension descriptor was filled successfully; nonzero on
  failure */
extern "C" int32_t duckdb_extension_core_functions_describe(
    duckdb_extension_descriptor *descriptor);

/** Register the statically linked extensions before the first database is
opened. The static local runs once, even with concurrent callers; calling the
registration again would be a no-op anyway.
@return true if registration succeeded */
static bool pt_duckdb_register_extensions() {
  static const int32_t result = duckdb_register_static_extension(
      duckdb_extension_core_functions_describe);

  return (result == 0);
}

/** Settings for every database: no network, no extension loading. */
static const char *pt_duckdb_settings[][2] = {
    {"autoinstall_known_extensions", "false"},
    {"autoload_known_extensions", "false"},
    {"checkpoint_threshold", "128 MiB"},
};

/** Open the database and its storage connection. The caller releases config
on every return and closes any partially opened database on failure. */
db_status_t storage::open_database(const char *path, duckdb_config &config,
                                   bool full_sync) {
  /* Build startup settings with automatic extension installation and loading
  disabled. */
  if (duckdb_create_config(&config) != DuckDBSuccess) {
    return (DB_OUT_OF_MEMORY);
  }

  for (size_t i = 0;
       i < sizeof(pt_duckdb_settings) / sizeof(pt_duckdb_settings[0]); ++i) {
    if (duckdb_set_config(config, pt_duckdb_settings[i][0],
                          pt_duckdb_settings[i][1]) != DuckDBSuccess) {
      return (db_status_t(DB_ERROR, "cannot configure DuckDB"));
    }
  }

  if (m_memory_limit_bytes != 0) {
    const std::string memory_limit =
        std::to_string(m_memory_limit_bytes) + " B";
    if (duckdb_set_config(config, "memory_limit", memory_limit.c_str()) !=
        DuckDBSuccess) {
      return (db_status_t(DB_INVALID_ARGUMENT,
                          "cannot configure DuckDB memory limit"));
    }
  }

  if (m_threads != 0) {
    const std::string threads = std::to_string(m_threads);
    if (duckdb_set_config(config, "threads", threads.c_str()) !=
        DuckDBSuccess) {
      return (
          db_status_t(DB_INVALID_ARGUMENT, "cannot configure DuckDB threads"));
    }
  }

  /* FULL differs from STANDARD only on macOS, where STANDARD may leave commits
  in the drive's cache. NONE could corrupt the file after a system crash. */
  if (duckdb_set_config(config, "fsync_mode",
                        full_sync ? "FULL" : "STANDARD") != DuckDBSuccess) {
    return (db_status_t(DB_ERROR, "cannot configure DuckDB fsync mode"));
  }

  /* Open the existing database file or create a new one with these settings. */
  char *error = nullptr;

  pt_duckdb_configure_row_groups(config);
  const duckdb_state result = duckdb_open_ext(path, &m_duckdb, config, &error);

  /* Preserve the diagnostic before releasing DuckDB's error text. */
  const db_status_t err = result == DuckDBSuccess ? db_status_t(DB_SUCCESS)
                                                  : pt_duckdb_error(error);
  duckdb_free(error);
  if (!err.ok()) {
    return (err);
  }

  /* Create the connection used by storage statements. */
  if (duckdb_connect(m_duckdb, &m_session.m_connection) != DuckDBSuccess) {
    return (db_status_t(DB_ERROR, "cannot connect to DuckDB"));
  }

  m_memory_limit_bytes = pt_duckdb_memory_limit_bytes(m_session.connection());

  int64_t threads = 0;
  if (const db_status_t err = pt_duckdb_query_integer(
          m_session.connection(), "SELECT current_setting('threads')", threads);
      !err.ok()) {
    return (err.with_context("cannot read DuckDB threads"));
  }

  if (threads < 1 || static_cast<uint64_t>(threads) > UINT32_MAX) {
    return (db_status_t(DB_ERROR, "invalid DuckDB thread setting"));
  }

  m_threads = static_cast<uint32_t>(threads);

  return (DB_SUCCESS);
}

/** Open DuckDB handles and initialize or restore the storage catalog. */
db_status_t storage::open_low(const char *dir,
                              uint32_t partition_duration_hours,
                              duckdb_config &config, bool full_sync,
                              bool initialize_catalog) {
  const std::string path = std::string(dir) + "/" + STORAGE_FILE_NAME;

  if (const db_status_t err = open_database(path.c_str(), config, full_sync);
      !err.ok()) {
    return (err);
  }

  /* This fresh connection has one persistent database. Views cannot be
  physical partitions, even when their names match. */
  pt_duckdb_rows_t tables;
  if (const db_status_t err = pt_duckdb_exec(
          m_session.connection(),
          "SELECT schema_name, table_name FROM system.main.duckdb_tables() "
          "WHERE NOT internal AND NOT temporary",
          tables);
      !err.ok()) {
    return (err);
  }

  /* A matching base table and column layout identifies a surviving catalog.
  So does the format prefix of _pt_state, which a newer format keeps. */
  storage_physical_columns_t phys_cols;
  for (const auto &def : storage_catalog_tables) {
    const bool exists =
        std::any_of(tables.begin(), tables.end(), [&](const auto &row) {
          return (row[0].m_string == "main" && row[1].m_string == def.m_name);
        });
    if (!exists) {
      continue;
    }

    if (phys_cols.empty()) {
      if (const db_status_t err =
              storage_read_physical_columns(m_session.connection(), phys_cols);
          !err.ok()) {
        return (err);
      }
    }
    if (def.validate(phys_cols).ok() || storage_has_format_prefix(phys_cols)) {
      return (load_catalog(phys_cols));
    }
  }

  /* A PulseTen WAL can survive the loss of all internal tables. */
  std::vector<std::string> names;
  if (const db_status_t err = os_dir_list(dir, names); !err.ok()) {
    return (err);
  }
  for (const std::string &name : names) {
    batch_seq_t first = 0;
    if (!wal_parse_file_name(name.c_str(), first) &&
        !wal_parse_incomplete_file_name(name, first)) {
      continue;
    }
    bool regular = false;
    const std::string candidate = std::string(dir) + "/" + name;
    if (const db_status_t err = os_file_is_regular(candidate.c_str(), regular);
        !err.ok()) {
      return (err);
    }
    if (regular) {
      return (storage_corruption("missing or invalid _pt_state"));
    }
  }

  /* A foreign table can have a partition name. Check its columns before
  treating it as evidence of a lost catalog. */
  for (const auto &row : tables) {
    const std::string &name = row[1].m_string;
    if (row[0].m_string != "main" || !storage_is_partition_name(name)) {
      continue;
    }
    if (phys_cols.empty()) {
      if (const db_status_t err =
              storage_read_physical_columns(m_session.connection(), phys_cols);
          !err.ok()) {
        return (err);
      }
    }
    const auto it = phys_cols.find(name);
    if (it != phys_cols.end() && storage_has_partition_layout(it->second)) {
      return (storage_corruption("missing or invalid _pt_state"));
    }
  }

  /* Tables account for their indexes and triggers. Other persistent objects
  can exist without a table, including an empty user schema. */
  int64_t has_user_objects = 0;
  if (tables.empty()) {
    if (const db_status_t err = pt_duckdb_query_integer(
            m_session.connection(),
            "SELECT EXISTS (SELECT 1 FROM ("
            "  SELECT database_name FROM system.main.duckdb_schemas()"
            "    WHERE NOT internal"
            "  UNION ALL SELECT database_name FROM system.main.duckdb_views()"
            "    WHERE NOT internal"
            "  UNION ALL SELECT database_name"
            "    FROM system.main.duckdb_sequences()"
            "  UNION ALL SELECT database_name FROM system.main.duckdb_types()"
            "    WHERE NOT internal"
            "  UNION ALL SELECT database_name"
            "    FROM system.main.duckdb_functions() WHERE NOT internal"
            ") objects"
            " JOIN system.main.duckdb_databases() db USING (database_name)"
            " WHERE NOT db.internal)",
            has_user_objects);
        !err.ok()) {
      return (err);
    }
  }

  if (!tables.empty() || has_user_objects != 0) {
    return (
        db_status_t(DB_ERROR, "not a PulseTen database: no valid _pt_state"));
  }

  if (!initialize_catalog) {
    return (storage_corruption("initialized storage catalog is missing"));
  }

  if (const db_status_t err = create_catalog(partition_duration_hours);
      !err.ok()) {
    return (err);
  }

  if (const db_status_t err =
          storage_read_physical_columns(m_session.connection(), phys_cols);
      !err.ok()) {
    return (err);
  }

  return (load_catalog(phys_cols));
}

/** Open native handles and load the catalog; all failures share one cleanup. */
db_status_t storage::open(const char *dir, uint32_t partition_duration_hours,
                          storage **out, uint64_t memory_limit_bytes,
                          uint32_t threads, bool full_sync) {
  *out = nullptr;

  storage *st = ut_new<storage>();
  if (st == nullptr) {
    return (DB_OUT_OF_MEMORY);
  }

  if (const db_status_t err =
          st->initialize(dir, partition_duration_hours, memory_limit_bytes,
                         threads, full_sync, true);
      !err.ok()) {
    ut_delete(st);

    return (err);
  }

  *out = st;

  return (DB_SUCCESS);
}

/** Configure and initialize storage before its owner publishes it. */
db_status_t storage::initialize(const char *dir,
                                uint32_t partition_duration_hours,
                                uint64_t memory_limit_bytes, uint32_t threads,
                                bool full_sync, bool initialize_catalog) {
  if (partition_duration_hours < 1 ||
      partition_duration_hours > STORAGE_MAX_PARTITION_HOURS) {
    return (
        db_status_t(DB_INVALID_ARGUMENT, "partition duration is out of range"));
  }

  if (threads > PT_DUCKDB_MAX_THREADS) {
    return (db_status_t(DB_INVALID_ARGUMENT,
                        "DuckDB threads must be at most " +
                            std::to_string(PT_DUCKDB_MAX_THREADS)));
  }

  if (memory_limit_bytes > PT_DUCKDB_MAX_MEMORY_LIMIT_BYTES) {
    return (db_status_t(DB_INVALID_ARGUMENT,
                        "DuckDB memory limit must be at most 2^53 bytes"));
  }

  if (!pt_duckdb_register_extensions()) {
    return (
        db_status_t(DB_ERROR, "cannot register DuckDB's built-in functions"));
  }

  m_memory_limit_bytes = memory_limit_bytes;
  m_threads = threads;

  duckdb_config config = nullptr;
  const db_status_t err = open_low(dir, partition_duration_hours, config,
                                   full_sync, initialize_catalog);
  duckdb_destroy_config(&config);

  return (err);
}

/** Reject duplicates before starting a declaration transaction. */
db_status_t storage::create_table(const std::string &name,
                                  uint32_t partition_hours,
                                  std::optional<uint32_t> retention_hours,
                                  db_table &table) {
  ut_lock_guard_t flush(m_flush_mutex);
  ut_write_lock<> snapshot(m_snapshot_mutex);

  if (const db_status_t err = status(); !err.ok()) {
    return (err);
  }

  if (m_catalog.m_time_series_tables.count(name) != 0) {
    return (db_status_t(DB_INVALID_ARGUMENT,
                        "time-series table already exists: " + name));
  }

  const db_status_t err =
      write_table_options(name, partition_hours, retention_hours);
  if (err.code() == DB_OUTCOME_UNKNOWN) {
    set_status(err);
  } else if (err.ok()) {
    /* Publish the declaration only after its catalog transaction commits. */
    ut_write_lock<> directory(m_tables_mutex);
    table.m_partition_duration_hours = partition_hours;
    table.m_retention_hours = retention_hours;
    table.m_declared.store(true);
    advance_snapshot_version();
  }

  return (err);
}

/** Drop a table and retire its logical incarnation under the same lock. */
db_status_t storage::drop_table(const std::string &name, db_table &table) {
  ut_lock_guard_t flush(m_flush_mutex);
  ut_write_lock<> snapshot(m_snapshot_mutex);

  if (const db_status_t err = status(); !err.ok()) {
    return (err);
  }

  const db_status_t err = drop_table_low(name);
  if (err.code() == DB_OUTCOME_UNKNOWN) {
    set_status(err);
  } else if (err.ok()) {
    /* Clear the dropped incarnation while retaining its stable name slot. */
    ut_lock_guard_t writes(m_write_mutex);
    ut_write_lock<> directory(m_tables_mutex);
    std::lock_guard<std::mutex> schemas(table.m_schema_mutex);

    table.store_latest_schema(schema_ref_t{});
    table.m_versions.clear();
    table.m_declared.store(false);
    table.m_partition_duration_hours = 0;
    table.m_retention_hours.reset();
    table.m_generation.store(table.generation() + 1);
    advance_snapshot_version();
  }

  return (err);
}

/** Remove stored data and metadata, preserving the flushed boundary and id. */
db_status_t storage::drop_table_low(const std::string &name) {
  const auto table = m_catalog.m_time_series_tables.find(name);
  if (table == m_catalog.m_time_series_tables.end()) {
    return (db_status_t(DB_INVALID_ARGUMENT,
                        "time-series table does not exist: " + name));
  }

  const uint64_t table_id = table->second.m_table_id;

  if (const db_status_t err = m_session.begin(); !err.ok()) {
    return (err);
  }

  for (const auto &[hour, partition] : table->second.m_partitions) {
    if (const db_status_t err = pt_duckdb_exec(
            m_session.connection(), "DROP TABLE " + partition.m_table_name);
        !err.ok()) {
      return (m_session.rollback(err));
    }
  }

  for (const char *directory :
       {"_pt_partitions", "_pt_columns", "_pt_tables"}) {
    if (const db_status_t err =
            pt_duckdb_exec(m_session.connection(),
                           "DELETE FROM " + std::string(directory) +
                               " WHERE table_id = " + std::to_string(table_id));
        !err.ok()) {
      return (m_session.rollback(err));
    }
  }

  if (const db_status_t err = UT_DEBUG_FAULT("storage.drop_table"); !err.ok()) {
    return (m_session.rollback(err));
  }

  if (const db_status_t err = m_session.commit(); !err.ok()) {
    return (err);
  }

  m_catalog.m_time_series_tables.erase(table);

  return (DB_SUCCESS);
}

/** Persist settings, keeping an existing schema and partition duration. */
db_status_t storage::set_table_options(const std::string &name,
                                       std::optional<uint32_t> retention_hours,
                                       db_table &table) {
  ut_lock_guard_t flush(m_flush_mutex);
  ut_write_lock<> snapshot(m_snapshot_mutex);

  if (const db_status_t err = status(); !err.ok()) {
    return (err);
  }

  const db_status_t err = write_table_options(
      name, table.m_partition_duration_hours, retention_hours);
  if (err.code() == DB_OUTCOME_UNKNOWN) {
    set_status(err);
  } else if (err.ok()) {
    {
      ut_write_lock<> directory(m_tables_mutex);
      table.m_retention_hours = retention_hours;
    }
    advance_snapshot_version();
    m_flusher_event.set();
  }

  return (err);
}

/** Commit metadata only, preserving an existing column directory. */
db_status_t storage::write_table_options(
    const std::string &name, uint32_t partition_hours,
    std::optional<uint32_t> retention_hours) {
  if (partition_hours == 0 || partition_hours > STORAGE_MAX_PARTITION_HOURS ||
      retention_hours.value_or(0) > STORAGE_MAX_RETENTION_HOURS) {
    return (db_status_t(DB_INVALID_ARGUMENT,
                        "table partition or retention hours out of range"));
  }

  const auto existing = m_catalog.m_time_series_tables.find(name);
  const bool creating = existing == m_catalog.m_time_series_tables.end();
  if (creating && m_catalog.m_next_table_id == UINT64_MAX) {
    return (DB_LIMIT_EXCEEDED);
  }

  if (!creating &&
      existing->second.m_partition_duration_hours != partition_hours) {
    return (db_status_t(DB_INVALID_ARGUMENT,
                        "table partition span is fixed: " + name));
  }

  const uint64_t id =
      creating ? m_catalog.m_next_table_id : existing->second.m_table_id;
  std::map<std::string, storage_table_t> pending;
  if (creating) {
    /* Allocate the new map node before committing the transaction. */
    storage_table_t &table = pending.try_emplace(name).first->second;
    table.m_table_id = id;
    table.m_schema.m_name = name;
    table.m_partition_duration_hours = partition_hours;
    table.m_retention_hours = retention_hours;
  }

  const std::string value =
      retention_hours ? std::to_string(*retention_hours) : "NULL";
  const std::string sql =
      creating ? "INSERT INTO _pt_tables VALUES (" + std::to_string(id) + ", " +
                     pt_duckdb_literal(name) + ", " +
                     std::to_string(partition_hours) + ", " + value + ")"
               : "UPDATE _pt_tables SET retention_hours = " + value +
                     " WHERE table_id = " + std::to_string(id);

  if (const db_status_t err = m_session.begin(); !err.ok()) {
    return (err);
  }

  if (const db_status_t err = pt_duckdb_exec(m_session.connection(), sql);
      !err.ok()) {
    return (m_session.rollback(err));
  }

  if (creating) {
    if (const db_status_t err = pt_duckdb_exec(
            m_session.connection(),
            "UPDATE _pt_state SET next_table_id = " + std::to_string(id + 1));
        !err.ok()) {
      return (m_session.rollback(err));
    }
  }

  if (const db_status_t err = UT_DEBUG_FAULT("storage.table_options");
      !err.ok()) {
    return (m_session.rollback(err));
  }

  if (const db_status_t err = m_session.commit(); !err.ok()) {
    return (err);
  }

  if (creating) {
    m_catalog.m_next_table_id = id + 1;
    m_catalog.m_time_series_tables.merge(pending);
  } else {
    existing->second.m_retention_hours = retention_hours;
  }

  return (DB_SUCCESS);
}

/** Select partitions without changing the catalog. */
void storage::collect_expired_partitions(
    int64_t now_us, uint32_t default_retention_hours,
    std::vector<storage_partition_key_t> &expired_partitions) const {
  ut_ad(m_flush_mutex.is_owned());

  expired_partitions.clear();

  /* Collect expired partitions using each table's effective retention. */
  for (const auto &[name, table] : m_catalog.m_time_series_tables) {
    const uint32_t retention =
        table.m_retention_hours.value_or(default_retention_hours);

    if (retention == 0) {
      continue;
    }

    const int64_t end_hour =
        ut_utc_hour(now_us - static_cast<int64_t>(retention) * UT_HOUR_US);

    for (const auto &[start_hour, partition] : table.m_partitions) {
      if (start_hour + table.m_partition_duration_hours > end_hour) {
        break;
      }

      expired_partitions.emplace_back(table.m_table_id, start_hour);
    }
  }

  return;
}

/** Commit partition deletion before removing its catalog entries. */
db_status_t storage::expire_partitions(
    const std::vector<storage_partition_key_t> &expired_partitions) {
  ut_ad(m_flush_mutex.is_owned());

  if (expired_partitions.empty()) {
    return (DB_SUCCESS);
  }

  ut_write_lock<> snapshot(m_snapshot_mutex);
  /* A WAL failure can fence the database while we scan or wait for the lock. */
  if (const db_status_t err = status(); !err.ok()) {
    return (err);
  }

  std::map<uint64_t, storage_table_t *> tables;
  for (auto &[name, table] : m_catalog.m_time_series_tables) {
    tables.emplace(table.m_table_id, &table);
  }

  /* The physical tables and their catalog rows go together. */
  if (const db_status_t err = m_session.begin(); !err.ok()) {
    return (err);
  }

  db_status_t err;
  for (const auto &[id, start_hour] : expired_partitions) {
    const storage_partition_t &p = tables.at(id)->m_partitions.at(start_hour);
    err =
        pt_duckdb_exec(m_session.connection(), "DROP TABLE " + p.m_table_name);
    if (!err.ok()) {
      break;
    }

    err = pt_duckdb_exec(
        m_session.connection(),
        "DELETE FROM _pt_partitions WHERE table_id = " + std::to_string(id) +
            " AND start_hour = " + std::to_string(start_hour));
    if (!err.ok()) {
      break;
    }
  }

  err = err.ok() ? m_session.commit() : m_session.rollback(err);
  if (!err.ok()) {
    if (err.code() == DB_OUTCOME_UNKNOWN) {
      set_status(err);
    }
    return (err);
  }

  for (const auto &[id, start_hour] : expired_partitions) {
    tables.at(id)->m_partitions.erase(start_hour);
  }
  advance_snapshot_version();
  m_stats.m_expired_partitions += expired_partitions.size();

  return (DB_SUCCESS);
}

/** Join the flusher before closing the WAL, memtable and DuckDB handles. */
void storage::close() {
  /* Only a fully opened database started the flusher. */
  const bool opened = m_flusher_started;

  stop_flusher();
  ut_a(m_writes.empty() && !m_write_active);

  /* A flush can commit after the flusher's last purge; delete what it stored
  so a closed database keeps no stored WAL. A failure leaves the files for
  the next open to purge. */
  if (opened) {
    static_cast<void>(purge_wal());
  }

  static_cast<void>(wal::destroy(m_wal));
  m_wal = nullptr;

  memtable::destroy(m_memtable);
  m_memtable = nullptr;

  duckdb_disconnect(&m_session.m_connection);
  duckdb_close(&m_duckdb);

  return;
}

/** Release handles left by successful or partial initialization. */
storage::~storage() {
  close();
}

/** Delete a storage owner; NULL is accepted. */
void storage::destroy(storage *st) {
  ut_delete(st);

  return;
}

/** Return the native database handle for opening query connections. */
duckdb_database storage::database() {
  return (m_duckdb);
}

/** Return the resolved memory budget for this open. */
uint64_t storage::memory_limit_bytes() const {
  return (m_memory_limit_bytes);
}

/** Return the effective execution thread setting selected at open. */
uint32_t storage::threads() const {
  return (m_threads);
}

/** Return the storage connection for database initialization. */
duckdb_connection storage::connection() {
  return (m_session.connection());
}

/* ======================= Transactional append ======================= */

/* Resolve tables, columns and partitions in a private catalog first, then
append each partition's rows in sequence order. Publish the catalog only after
its metadata and rows have committed in the same transaction. */

/** The rows of one write that fall in one partition, in batch order. */
struct storage_slice_t {
  /** Write containing the selected rows; valid throughout the append. */
  const storage_write_t *m_write{nullptr};

  /** Indexes of its rows that fall in the partition. */
  std::vector<uint32_t> m_row_selection;
};

/** Staged partition metadata and its slices, in write sequence order. */
struct storage_partition_append_t {
  storage_partition_append_t(const storage_partition_t &partition,
                             const schema_t &schema)
      : m_partition(&partition), m_schema(&schema) {}

  /** Stable entry in the staged catalog. */
  const storage_partition_t *const m_partition;

  /** Schema in the staged catalog, including later additions in this append. */
  const schema_t *const m_schema;

  /** Slices in write sequence order. */
  std::vector<storage_slice_t> m_slices;
};

/** One append's metadata work and partition append plan. */
class storage::append_context final : private ut_noncopyable {
 public:
  /** Stage catalog changes in the active transaction. */
  append_context(pt_duckdb_session &session, const storage_catalog_t &base,
                 storage_catalog_t &changes)
      : m_session(&session), m_base(&base), m_changes(&changes) {}

  /** Prepare the target table and group a batch's rows by partition. */
  db_status_t prepare_batch_append(const storage_write_t &w);

  /** Persist touched partition counts and the new stored boundary. */
  db_status_t update_catalog();

  /** Append all resolved partition slices in plan order. */
  db_status_t append_rows();

 private:
  /** Find or create the stored logical table. */
  db_status_t ensure_table(const std::string &name, storage_table_t *&out);

  /** Extend the stored logical column directory. */
  db_status_t ensure_schema(storage_table_t &table, const schema_t *schema);

  /** Find or create a physical time partition. */
  db_status_t ensure_partition(storage_table_t &table,
                               const storage_table_t *base_table,
                               int64_t start_hour, const schema_t *schema,
                               storage_partition_t *&out);

  /** Add missing physical columns to the partition. */
  db_status_t ensure_columns(uint64_t table_id, storage_partition_t &p,
                             const schema_t *schema);

  /** Append the planned slices of a partition. */
  db_status_t append_partition(const storage_partition_t *p,
                               const schema_t *full,
                               const std::vector<storage_slice_t> &slices);

  /** Session running the append transaction. */
  pt_duckdb_session *const m_session;

  /** Committed metadata, unchanged until the append commits. */
  const storage_catalog_t *const m_base;

  /** Uncommitted metadata; only touched entries are copied here. */
  storage_catalog_t *const m_changes;

  /** Pending appends ordered by table ID and partition start hour. */
  std::map<storage_partition_key_t, storage_partition_append_t>
      m_partition_appends;
};

/** Find the table of a write, adding it to the catalog and _pt_tables if it is
new.
@param[in]  name  normalized logical table name
@return DB_SUCCESS, DB_LIMIT_EXCEEDED if table ids are exhausted, or a
  catalog insertion error */
db_status_t storage::append_context::ensure_table(const std::string &name,
                                                  storage_table_t *&out) {
  std::map<std::string, storage_table_t>::iterator it =
      m_changes->m_time_series_tables.find(name);

  if (it != m_changes->m_time_series_tables.end()) {
    out = &it->second;

    return (DB_SUCCESS);
  }

  const auto existing = m_base->m_time_series_tables.find(name);
  if (existing != m_base->m_time_series_tables.end()) {
    const storage_table_t &base = existing->second;
    storage_table_t &table =
        m_changes->m_time_series_tables.try_emplace(name).first->second;

    /* Stage table metadata now and copy partitions as writes reach them. */
    table.m_table_id = base.m_table_id;
    table.m_partition_duration_hours = base.m_partition_duration_hours;
    table.m_retention_hours = base.m_retention_hours;
    table.m_schema = base.m_schema;
    out = &table;

    return (DB_SUCCESS);
  }

  if (m_changes->m_next_table_id == std::numeric_limits<uint64_t>::max()) {
    return (db_status_t(DB_LIMIT_EXCEEDED, "table ids are exhausted"));
  }

  storage_table_t table;
  table.m_table_id = m_changes->m_next_table_id++;
  table.m_partition_duration_hours = m_base->m_partition_duration_hours;
  table.m_schema.m_name = name;

  const std::string sql =
      "INSERT INTO _pt_tables VALUES (" + std::to_string(table.m_table_id) +
      ", " + pt_duckdb_literal(name) + ", " +
      std::to_string(table.m_partition_duration_hours) + ", NULL)";

  if (const db_status_t status = pt_duckdb_exec(m_session->connection(), sql);
      !status.ok()) {
    return (status);
  }

  out = &m_changes->m_time_series_tables.emplace(name, std::move(table))
             .first->second;

  return (DB_SUCCESS);
}

/** Extend the stored column directory when a write adds columns.
Older batches may use any valid prefix of the current directory.
@return DB_SUCCESS, DB_INVALID_ARGUMENT for an invalid directory, or
  a classified DuckDB catalog failure */
db_status_t storage::append_context::ensure_schema(storage_table_t &table,
                                                   const schema_t *schema) {
  const schema_t &stored = table.m_schema;
  const size_t n_stored = stored.m_columns.size();
  const size_t n_common = std::min(n_stored, schema->m_columns.size());

  for (size_t i = 0; i < n_common; ++i) {
    const schema_column_t &a = stored.m_columns[i];
    const schema_column_t &b = schema->m_columns[i];

    if (a.m_id != b.m_id || a.m_name != b.m_name ||
        a.m_column_type != b.m_column_type || a.m_data_type != b.m_data_type) {
      return (db_status_t(DB_INVALID_ARGUMENT,
                          "schema changes an existing column"));
    }
  }

  if (schema->m_columns.size() <= n_stored) {
    return (DB_SUCCESS);
  }

  for (size_t i = n_stored; i < schema->m_columns.size(); ++i) {
    const schema_column_t &c = schema->m_columns[i];
    const std::string sql =
        "INSERT INTO _pt_columns VALUES (" + std::to_string(table.m_table_id) +
        ", " + std::to_string(c.m_id) + ", " + pt_duckdb_literal(c.m_name) +
        ", " + std::to_string(static_cast<int>(c.m_column_type)) + ", " +
        std::to_string(static_cast<int>(c.m_data_type)) + ")";

    if (const db_status_t err = pt_duckdb_exec(m_session->connection(), sql);
        !err.ok()) {
      return (err);
    }
  }

  table.m_schema = *schema;

  return (DB_SUCCESS);
}

/** Find a partition, creating its physical table if it is new.
@param[in]  start_hour  first UTC hour of the partition, relative to
                       1970-01-01
@return DB_SUCCESS or a classified DuckDB creation failure */
db_status_t storage::append_context::ensure_partition(
    storage_table_t &table, const storage_table_t *base_table,
    int64_t start_hour, const schema_t *schema, storage_partition_t *&out) {
  const auto it = table.m_partitions.find(start_hour);
  if (it != table.m_partitions.end()) {
    out = &it->second;

    return (DB_SUCCESS);
  }

  if (base_table != nullptr) {
    const auto existing = base_table->m_partitions.find(start_hour);
    if (existing != base_table->m_partitions.end()) {
      out = &table.m_partitions.emplace(start_hour, existing->second)
                 .first->second;

      return (DB_SUCCESS);
    }
  }

  storage_partition_t p;
  p.m_start_hour = start_hour;
  p.m_table_name = storage_partition_name(table.m_table_id, start_hour);
  p.m_column_count = static_cast<uint32_t>(schema->m_columns.size());

  /* The columns by id. The time column must lie in the partition's
  hours. */
  std::string sql = "CREATE TABLE " + p.m_table_name + " (";

  for (uint32_t c = 0; c < p.m_column_count; ++c) {
    sql += 'c';
    sql += std::to_string(c);
    sql += ' ';
    sql += schema_data_type_name(schema->m_columns[c].m_data_type);
    sql += ", ";
  }

  const int64_t end_hour = start_hour + table.m_partition_duration_hours;

  sql += "CHECK (c0 >= " + ut_timestamp_literal(start_hour * UT_HOUR_US) +
         " AND c0 < " + ut_timestamp_literal(end_hour * UT_HOUR_US) + "))";

  if (const db_status_t status = pt_duckdb_exec(m_session->connection(), sql);
      !status.ok()) {
    return (status);
  }

  sql = "INSERT INTO _pt_partitions VALUES (" +
        std::to_string(table.m_table_id) + ", " + std::to_string(start_hour) +
        ", " + std::to_string(p.m_column_count) + ")";

  if (const db_status_t status = pt_duckdb_exec(m_session->connection(), sql);
      !status.ok()) {
    return (status);
  }

  out = &table.m_partitions.emplace(start_hour, std::move(p)).first->second;

  return (DB_SUCCESS);
}

/** Add to a partition the columns a write has and it lacks.
@param[in]  schema  write schema whose missing columns must be added
@return DB_SUCCESS or a classified DuckDB failure when adding a column */
db_status_t storage::append_context::ensure_columns(uint64_t table_id,
                                                    storage_partition_t &p,
                                                    const schema_t *schema) {
  const uint32_t before = p.m_column_count;
  while (p.m_column_count < schema->m_columns.size()) {
    const schema_column_t &c = schema->m_columns[p.m_column_count];

    const std::string sql = "ALTER TABLE " + p.m_table_name + " ADD COLUMN c" +
                            std::to_string(c.m_id) + " " +
                            schema_data_type_name(c.m_data_type);

    if (const db_status_t status = pt_duckdb_exec(m_session->connection(), sql);
        !status.ok()) {
      return (status);
    }

    p.m_column_count++;
  }

  if (p.m_column_count != before) {
    return (pt_duckdb_exec(
        m_session->connection(),
        "UPDATE _pt_partitions SET n_cols = " +
            std::to_string(p.m_column_count) +
            " WHERE table_id = " + std::to_string(table_id) +
            " AND start_hour = " + std::to_string(p.m_start_hour)));
  }

  return (DB_SUCCESS);
}

/** Prepare the table, columns and partitions for a batch, then add its rows
to the append plan by partition.
@return DB_SUCCESS or the table/schema/partition catalog error */
db_status_t storage::append_context::prepare_batch_append(
    const storage_write_t &w) {
  storage_table_t *table = nullptr;

  if (const db_status_t err = ensure_table(w.m_batch->m_table_name, table);
      !err.ok()) {
    return (err);
  }

  if (const db_status_t err = ensure_schema(*table, w.m_schema); !err.ok()) {
    return (err);
  }

  const auto base = m_base->m_time_series_tables.find(w.m_batch->m_table_name);
  const storage_table_t *base_table =
      base == m_base->m_time_series_tables.end() ? nullptr : &base->second;

  /* Group the rows by partition, keeping their order. */
  std::map<int64_t, std::vector<uint32_t>> parts;
  const std::vector<int64_t> &times = w.m_batch->m_columns[0].m_integers;
  const uint32_t n_rows = w.m_batch->m_row_count;
  const uint32_t hours = table->m_partition_duration_hours;
  const int64_t width_us = hours * UT_HOUR_US;

  uint32_t r = 0;
  while (r < n_rows) {
    const int64_t partition = storage_floor_div(times[r], width_us);
    const int64_t start_us = partition * width_us;
    const int64_t end_us = start_us + width_us;
    std::vector<uint32_t> &rows = parts[partition * hours];

    /* Consecutive rows in the same partition share one lookup. */
    do {
      rows.push_back(r++);
    } while (r < n_rows && times[r] >= start_us && times[r] < end_us);
  }

  std::map<int64_t, std::vector<uint32_t>>::iterator it;

  for (it = parts.begin(); it != parts.end(); ++it) {
    storage_partition_t *p = nullptr;

    if (const db_status_t err =
            ensure_partition(*table, base_table, it->first, w.m_schema, p);
        !err.ok()) {
      return (err);
    }

    if (const db_status_t err =
            ensure_columns(table->m_table_id, *p, w.m_schema);
        !err.ok()) {
      return (err);
    }

    storage_slice_t slice;
    slice.m_write = &w;
    slice.m_row_selection.swap(it->second);

    const storage_partition_key_t key(table->m_table_id, it->first);
    storage_partition_append_t &append =
        m_partition_appends.try_emplace(key, *p, table->m_schema).first->second;

    append.m_slices.push_back(std::move(slice));
  }

  return (DB_SUCCESS);
}

/** A data chunk being filled for one partition: c0 .. c<n_cols - 1>. */
class storage_chunk final : private ut_noncopyable {
 public:
  /** Release the native chunk. */
  ~storage_chunk() { duckdb_destroy_data_chunk(&m_chunk); }

  /** Allocate buffers for a physical partition's column prefix. */
  db_status_t init(const schema_t *full, uint32_t n_cols);

  /** Start filling the chunk again, refreshing its native buffers. */
  void reset();

  /** Append one batch row; absent trailing columns become NULL. */
  void add_row(const batch_t *batch, uint32_t row);

  /** Copy a contiguous selection into the remaining vector space. */
  void add_range(const batch_t &batch, uint32_t first, size_t count);

  /** Number of rows that fit before sending this chunk. */
  size_t remaining() const { return (m_row_capacity - m_row_count); }

  /** Pass filled rows to an appender and reset the chunk. */
  bool append_to(duckdb_appender app);

  /** Check whether the next row requires appending this chunk first. */
  bool full() const { return (m_row_count == m_row_capacity); }

 private:
  /** Allocate on the first NULL so DuckDB can skip checks for dense columns. */
  uint64_t *validity(size_t k) {
    if (m_validity[k] == nullptr) {
      duckdb_vector_ensure_validity_writable(m_vectors[k]);
      m_validity[k] = duckdb_vector_get_validity(m_vectors[k]);
    }

    return (m_validity[k]);
  }

  /** Assign one packed string to a DuckDB vector. */
  void set_string(size_t column, idx_t dest, const batch_column_t &values,
                  size_t row) {
    const uint32_t start = values.m_string_offsets[row];
    const uint32_t len = values.m_string_offsets[row + 1] - start;

    ut_ad(start <= values.m_string_data.size() &&
          len <= values.m_string_data.size() - start);

    /* Both ingest and WAL recovery validate UTF-8 before flush. */
    duckdb_unsafe_vector_assign_string_element_len(
        m_vectors[column], dest, values.m_string_data.data() + start, len);
  }

  /** The chunk, reused for every batch of rows. */
  duckdb_data_chunk m_chunk{nullptr};

  /** Column types of the partition, c0 first. */
  std::vector<data_type_t> m_data_types;

  /** Rows a chunk can hold. */
  idx_t m_row_capacity{0};

  /** Rows in it now. */
  idx_t m_row_count{0};

  /** Vector of each chunk column. */
  std::vector<duckdb_vector> m_vectors;

  /** Data of each chunk column. */
  std::vector<void *> m_data;

  /** Validity mask of each chunk column. */
  std::vector<uint64_t *> m_validity;
};

/** Empty the chunk and look up its column buffers again. */
void storage_chunk::reset() {
  duckdb_data_chunk_reset(m_chunk);

  for (size_t i = 0; i < m_vectors.size(); ++i) {
    duckdb_vector v = duckdb_data_chunk_get_vector(m_chunk, i);

    m_vectors[i] = v;
    m_data[i] = duckdb_vector_get_data(v);
    m_validity[i] = nullptr;
  }

  m_row_count = 0;

  return;
}

/** Create the chunk for a partition's columns.
@return DB_SUCCESS or DB_OUT_OF_MEMORY if DuckDB cannot create the chunk */
db_status_t storage_chunk::init(const schema_t *full, uint32_t n_cols) {
  const size_t n = n_cols;

  m_data_types.resize(n_cols);
  m_vectors.resize(n);
  m_data.resize(n);
  m_validity.resize(n);

  {
    std::vector<duckdb_logical_type> logical(n);

    for (uint32_t k = 0; k < n_cols; ++k) {
      m_data_types[k] = full->m_columns[k].m_data_type;
      logical[k] =
          duckdb_create_logical_type(pt_duckdb_convert_type(m_data_types[k]));
    }

    m_chunk = duckdb_create_data_chunk(logical.data(), n);
    for (duckdb_logical_type &type : logical) {
      duckdb_destroy_logical_type(&type);
    }
  }

  if (m_chunk == nullptr) {
    return (DB_OUT_OF_MEMORY);
  }

  m_row_capacity = duckdb_vector_size();
  reset();

  return (DB_SUCCESS);
}

/** Copy row r of a batch into the next row of the chunk. Columns the batch
does not have, because they were added later, are NULL. */
void storage_chunk::add_row(const batch_t *batch, uint32_t r) {
  ut_ad(m_row_count < m_row_capacity);
  ut_ad(r < batch->m_row_count);

  const idx_t i = m_row_count;

  for (size_t k = 0; k < m_data_types.size(); ++k) {
    /* An older batch lacks the columns added after it. */
    if (k >= batch->m_columns.size() || batch->m_columns[k].m_nulls[r]) {
      duckdb_validity_set_row_invalid(validity(k), i);
      continue;
    }

    const batch_column_t &col = batch->m_columns[k];

    switch (m_data_types[k]) {
      case data_type_t::BOOLEAN:
        static_cast<bool *>(m_data[k])[i] = col.m_booleans[r] != 0;

        break;
      case data_type_t::BIGINT:
        static_cast<int64_t *>(m_data[k])[i] = col.m_integers[r];

        break;
      case data_type_t::DOUBLE:
        static_cast<double *>(m_data[k])[i] = col.m_doubles[r];

        break;
      case data_type_t::TIMESTAMP:
        static_cast<duckdb_timestamp *>(m_data[k])[i].micros =
            col.m_integers[r];

        break;
      case data_type_t::VARCHAR:
        set_string(k, i, col, r);

        break;
    }
  }

  m_row_count++;

  return;
}

/** Copy fixed-width values in bulk and apply their NULL flags separately. */
void storage_chunk::add_range(const batch_t &batch, uint32_t first,
                              size_t count) {
  ut_ad(count <= remaining() && first + count <= batch.m_row_count);

  for (size_t k = 0; k < m_data_types.size(); ++k) {
    if (k >= batch.m_columns.size()) {
      pt_duckdb_set_null_range(validity(k), m_row_count, count);
      continue;
    }

    const batch_column_t &col = batch.m_columns[k];
    switch (m_data_types[k]) {
      case data_type_t::BOOLEAN:
        std::copy_n(col.m_booleans.data() + first, count,
                    static_cast<bool *>(m_data[k]) + m_row_count);

        break;
      case data_type_t::BIGINT:
        std::copy_n(col.m_integers.data() + first, count,
                    static_cast<int64_t *>(m_data[k]) + m_row_count);

        break;
      case data_type_t::TIMESTAMP:
        static_assert(sizeof(duckdb_timestamp) == sizeof(int64_t) &&
                      offsetof(duckdb_timestamp, micros) == 0 &&
                      std::is_trivially_copyable_v<duckdb_timestamp>);
        std::memcpy(static_cast<duckdb_timestamp *>(m_data[k]) + m_row_count,
                    col.m_integers.data() + first,
                    count * sizeof(duckdb_timestamp));

        break;
      case data_type_t::DOUBLE:
        std::copy_n(col.m_doubles.data() + first, count,
                    static_cast<double *>(m_data[k]) + m_row_count);

        break;
      case data_type_t::VARCHAR:
        for (size_t i = 0; i < count; ++i) {
          if (col.m_nulls[first + i]) {
            duckdb_validity_set_row_invalid(validity(k), m_row_count + i);
          } else {
            set_string(k, m_row_count + i, col, first + i);
          }
        }

        continue;
    }

    const uint8_t *nulls = col.m_nulls.data() + first;
    if (memchr(nulls, 1, count) == nullptr) {
      continue;
    }

    uint64_t *mask = validity(k);
    for (size_t i = 0; i < count; ++i) {
      if (nulls[i]) {
        duckdb_validity_set_row_invalid(mask, m_row_count + i);
      }
    }
  }

  m_row_count += count;

  return;
}

/** Hand the filled rows of the chunk to the appender and start over.
@return true if the chunk is empty or DuckDB accepts it; false on append
  failure */
bool storage_chunk::append_to(duckdb_appender app) {
  if (m_row_count == 0) {
    return (true);
  }

  duckdb_data_chunk_set_size(m_chunk, m_row_count);

  const bool ok = duckdb_append_data_chunk(app, m_chunk) == DuckDBSuccess;

  reset();

  return (ok);
}

/** Copy an appender failure before releasing the handle.
@return the classified DuckDB failure */
static db_status_t storage_appender_error(duckdb_appender app) {
  UT_DEBUG_SYNC("storage.appender.error");
  if (app == nullptr) {
    return (pt_duckdb_error(nullptr));
  }

  duckdb_error_data error = duckdb_appender_error_data(app);
  const db_status_t status =
      duckdb_error_data_has_error(error)
          ? pt_duckdb_error(duckdb_error_data_error_type(error),
                            duckdb_error_data_message(error))
          : pt_duckdb_error(nullptr);
  duckdb_destroy_error_data(&error);

  return (status);
}

/** Append all slices, then check flush and close. The caller destroys the
appender. */
static db_status_t storage_append_slices(
    storage_chunk &chunk, duckdb_appender appender,
    const std::vector<storage_slice_t> &slices) {
  for (size_t s = 0; s < slices.size(); ++s) {
    const storage_slice_t &slice = slices[s];

    const auto &rows = slice.m_row_selection;
    for (size_t i = 0; i < rows.size();) {
      const size_t count = std::min(chunk.remaining(), rows.size() - i);

      /* Row indices strictly increase, so a span of count - 1 between the
      first and last indices means the selected rows are consecutive. */
      if (count >= 8 && rows[i + count - 1] - rows[i] == count - 1) {
        chunk.add_range(*slice.m_write->m_batch, rows[i], count);
      } else {
        for (size_t j = 0; j < count; ++j) {
          chunk.add_row(slice.m_write->m_batch, rows[i + j]);
        }
      }

      i += count;
      if (chunk.full() && !chunk.append_to(appender)) {
        return (storage_appender_error(appender));
      }
    }
  }

  if (!chunk.append_to(appender)) {
    return (storage_appender_error(appender));
  }

  /* Appended data is buffered; flushing it checks the rows and hands them
  to the transaction. Its result must be checked like any other. */
  UT_DEBUG_SYNC("storage.appender.before_flush");

  if (duckdb_appender_flush(appender) != DuckDBSuccess) {
    return (storage_appender_error(appender));
  }

  if (duckdb_appender_close(appender) != DuckDBSuccess) {
    return (storage_appender_error(appender));
  }

  return (DB_SUCCESS);
}

/** Phase 2 for one partition: append the rows of all its slices.
@return DB_SUCCESS, DB_OUT_OF_MEMORY if chunk creation fails, or a classified
  DuckDB appender failure */
db_status_t storage::append_context::append_partition(
    const storage_partition_t *p, const schema_t *full,
    const std::vector<storage_slice_t> &slices) {
  ut_a(p->m_column_count <= full->m_columns.size());

  storage_chunk chunk;

  if (const db_status_t err = chunk.init(full, p->m_column_count); !err.ok()) {
    return (db_status_t(err.code(), "cannot create a data chunk"));
  }

  duckdb_appender appender = nullptr;
  if (duckdb_appender_create(m_session->connection(), nullptr,
                             p->m_table_name.c_str(),
                             &appender) != DuckDBSuccess) {
    const db_status_t err = storage_appender_error(appender);
    static_cast<void>(duckdb_appender_destroy(&appender));

    return (err);
  }

  const db_status_t err = storage_append_slices(chunk, appender, slices);
  static_cast<void>(duckdb_appender_destroy(&appender));

  return (err);
}

/** Persist the stored boundary and next table identity.
@return DB_SUCCESS or a classified DuckDB catalog-update failure */
db_status_t storage::append_context::update_catalog() {
  const std::string sql =
      "UPDATE _pt_state SET flushed_seq = " +
      std::to_string(m_changes->m_flushed_seq) +
      ", next_table_id = " + std::to_string(m_changes->m_next_table_id);

  return (pt_duckdb_exec(m_session->connection(), sql));
}

/** Assert batch and schema consistency before the transaction. */
void storage::validate_append(const storage_write_t *writes, size_t n) const {
  ut_a(writes != nullptr);
  ut_a(n > 0);

  for (size_t i = 0; i < n; ++i) {
    const storage_write_t &w = writes[i];

    ut_a(w.m_batch != nullptr);
    ut_a(w.m_schema != nullptr);
    ut_a(w.m_batch->m_row_count > 0);
    ut_a(w.m_schema->m_name == w.m_batch->m_table_name);
    ut_a(!w.m_batch->m_columns.empty());
    ut_a(w.m_schema->m_columns.size() >= w.m_batch->m_columns.size());

    for (size_t c = 0; c < w.m_batch->m_columns.size(); ++c) {
      ut_a(w.m_batch->m_columns[c].m_data_type ==
           w.m_schema->m_columns[c].m_data_type);
      ut_ad(w.m_batch->m_columns[c].validate(w.m_batch->m_row_count));
    }
  }

  return;
}

/** Append all partitions after metadata resolution has completed. */
db_status_t storage::append_context::append_rows() {
  for (const auto &[key, append] : m_partition_appends) {
    if (const db_status_t err = append_partition(
            append.m_partition, append.m_schema, append.m_slices);
        !err.ok()) {
      return (err);
    }
  }

  return (DB_SUCCESS);
}

/** Store writes inside the transaction, with pending catalog changes.
@param[in]  writes  consecutive writes starting immediately after the
                    stored sequence number
@return DB_SUCCESS, DB_CORRUPTION for a changed stored boundary, or a
  catalog/appender error; the caller handles rollback */
db_status_t storage::append_low(const storage_write_t *writes, size_t n,
                                storage_catalog_t &next) {
  /* The file must still be where this handle left it. */
  int64_t flushed_seq = 0;
  if (const db_status_t status = pt_duckdb_query_integer(
          m_session.connection(), "SELECT flushed_seq FROM _pt_state",
          flushed_seq);
      !status.ok()) {
    return (status);
  }

  if (static_cast<batch_seq_t>(flushed_seq) != m_catalog.m_flushed_seq) {
    return (db_status_t(DB_CORRUPTION,
                        "flushed_seq in the file differs from the open state"));
  }

  /* Phase 1: tables, column directories and partitions. */
  append_context context(m_session, m_catalog, next);

  for (size_t i = 0; i < n; ++i) {
    if (const db_status_t err = context.prepare_batch_append(writes[i]);
        !err.ok()) {
      return (err);
    }
  }

  /* Phase 2: the rows, one appender per partition. */
  if (const db_status_t appended = context.append_rows(); !appended.ok()) {
    return (appended);
  }

  if (const db_status_t err = UT_DEBUG_FAULT("storage.append"); !err.ok()) {
    return (err);
  }

  return (context.update_catalog());
}

/** Stage the selected writes while readers continue using the old catalog. */
db_status_t storage::prepare_append(batch_seq_t base_seq,
                                    const storage_write_t *writes, size_t n,
                                    storage_catalog_t &next) {
  ut_ad(m_flush_mutex.is_owned());

  ut_a(base_seq == m_catalog.m_flushed_seq);
  ut_a(n <= UINT64_MAX - base_seq);

  validate_append(writes, n);

  if (const db_status_t err = m_session.begin(); !err.ok()) {
    return (err);
  }

  next.m_wal_id = m_catalog.m_wal_id;
  next.m_flushed_seq = base_seq + n;
  next.m_next_table_id = m_catalog.m_next_table_id;
  next.m_partition_duration_hours = m_catalog.m_partition_duration_hours;

  if (const db_status_t err = append_low(writes, n, next); !err.ok()) {
    return (m_session.rollback(err));
  }

  UT_DEBUG_SYNC("storage.append.before_commit");

  return (DB_SUCCESS);
}

/** Install the catalog changes of a committed flush. */
void storage::publish_append(storage_catalog_t &next) {
  ut_ad(m_flush_mutex.is_owned());
  ut_ad(m_snapshot_mutex.is_owned());

  for (auto &[name, table] : next.m_time_series_tables) {
    const auto existing = m_catalog.m_time_series_tables.find(name);
    if (existing == m_catalog.m_time_series_tables.end()) {
      continue;
    }

    storage_table_t &stored = existing->second;
    std::swap(stored.m_schema, table.m_schema);

    for (auto &[hour, partition] : table.m_partitions) {
      const auto part = stored.m_partitions.find(hour);
      if (part != stored.m_partitions.end()) {
        std::swap(part->second, partition);
      }
    }

    stored.m_partitions.merge(table.m_partitions);
  }

  m_catalog.m_time_series_tables.merge(next.m_time_series_tables);
  m_catalog.m_flushed_seq = next.m_flushed_seq;
  m_catalog.m_next_table_id = next.m_next_table_id;

  return;
}

/* ============================ Recovery ============================== */

/** Restore runtime state before admitting operations. */
db_status_t storage::recover(const char *dir,
                             const runtime_options_t &options) {
  m_options = options;

  /* The memtable is created at F; replay appends to it. */
  if (const db_status_t err = init_memtable(); !err.ok()) {
    return (err);
  }

  /* Replay resolves stored column ids against the table directory. */
  if (const db_status_t err = restore_table_directory(); !err.ok()) {
    return (err);
  }

  return (open_wal(dir));
}

/** Pending rows across all tables that make a flush due. */
static constexpr uint64_t STORAGE_FLUSH_ROWS = 204800;

/** Add newly visible or retried writes to the next flush. */
void storage::update_flush_triggers(
    write_counts_t added, std::chrono::steady_clock::time_point deadline) {
  using clock = std::chrono::steady_clock;
  using std::memory_order_relaxed;

  const auto rows =
      m_pending_flush.m_rows.fetch_add(added.m_rows, memory_order_relaxed);
  const auto bytes =
      m_pending_flush.m_bytes.fetch_add(added.m_bytes, memory_order_relaxed);
  auto current = m_pending_flush.m_deadline.load(memory_order_relaxed);
  const uint64_t threshold = m_options.m_flush_threshold_bytes;
  if (rows + added.m_rows >= STORAGE_FLUSH_ROWS ||
      (threshold != 0 && bytes + added.m_bytes >= threshold)) {
    deadline = clock::time_point::min();
  } else if (deadline == clock::time_point::max()) {
    if (current != clock::time_point::max()) {
      return;
    }
    deadline =
        clock::now() + std::chrono::milliseconds(m_options.m_flush_interval_ms);
  }

  /* A concurrent publication or retry may already have set an earlier time. */
  while (deadline < current) {
    if (m_pending_flush.m_deadline.compare_exchange_weak(
            current, deadline, memory_order_relaxed)) {
      if (deadline == clock::time_point::min()) {
        m_flusher_event.set();
      }
      break;
    }
  }

  return;
}

/** Replay one record after F into the memtable.
REQUIRES: WAL recovery passes F + 1, F + 2, ... in order without a gap.
@return DB_SUCCESS, DB_CORRUPTION, or the error of the failed step */
db_status_t storage::replay(void *ctx, batch_seq_t seq,
                            const unsigned char *payload, size_t len) {
  storage &st = *static_cast<storage *>(ctx);

  ingest_plan_t plan;

  if (const db_status_t err = ingest_decode(payload, len, plan); !err.ok()) {
    return (err);
  }

  db_table *table = nullptr;
  if (const db_status_t err =
          st.install_table_slot(plan.m_batch.m_table_name, table);
      !err.ok()) {
    return (err);
  }

  write_counts_t counts;
  counts.m_rows = plan.m_batch.m_row_count;
  if (const db_status_t err = st.restore_write(
          *table, st.m_memtable, seq, plan,
          st.m_catalog.m_partition_duration_hours, counts.m_bytes);
      !err.ok()) {
    return (err);
  }

  /* Replay is in order, so this never waits. */
  st.m_memtable->publish(seq);
  st.update_flush_triggers(counts);

  return (DB_SUCCESS);
}

/** Create the memtable at F; replay and directory restoration build on it. */
db_status_t storage::init_memtable() {
  return (memtable::create(m_catalog.m_flushed_seq,
                           m_options.m_memtable_limit_bytes, &m_memtable));
}

/** Rebuild the runtime table directory from the stored catalog.
REQUIRES: the memtable exists at F.
Must run before open_wal(): replay resolves stored column ids and schema
versions against these entries. */
db_status_t storage::restore_table_directory() {
  for (const auto &[name, table] : m_catalog.m_time_series_tables) {
    db_table *target = nullptr;
    const db_status_t err = table.initialized()
                                ? restore_schema(table.m_schema, target)
                                : restore_declared(name, target);
    if (!err.ok()) {
      return (err);
    }

    target->m_partition_duration_hours = table.m_partition_duration_hours;
    target->m_retention_hours = table.m_retention_hours;
  }

  return (DB_SUCCESS);
}

/** Recover the WAL after the stored boundary and verify sequence continuity. */
db_status_t storage::open_wal(const char *dir) {
  ut_a(dir != nullptr);
  /* Replay must verify the identity that the catalog rejected when zero. */
  ut_a(m_catalog.m_wal_id != 0);

  m_wal = ut_new<wal>(m_options.m_wal_file_size_bytes);
  if (m_wal == nullptr) {
    return (DB_OUT_OF_MEMORY);
  }

  wal_recovery_t wal_recovery;
  if (const db_status_t err =
          m_wal->open_low(dir, storage::replay, this, wal_recovery,
                          m_catalog.m_wal_id, m_options.m_wal_sync,
                          m_catalog.m_flushed_seq, m_catalog.m_flushed_seq);
      !err.ok()) {
    return (err);
  }

  /* Replay made every write after F visible, in order. */
  memtable::stats_t stats;
  m_memtable->stats(stats);

  ut_a(stats.m_flushed_seq == m_catalog.m_flushed_seq);
  ut_a(stats.m_visible_seq == wal_recovery.m_last_seq);

  m_next_seq = stats.m_visible_seq + 1;

  return (DB_SUCCESS);
}

/* ========================= Table directory ========================= */

/** Claim a slot under the cache lock; a provisional slot lives on the claim. */
db_status_t storage::acquire_table_slot(const std::string &name, db_table *&out,
                                        db_table_lock_guard &guard) {
  ut_ad(guard.m_table == nullptr && guard.m_storage == nullptr);

  out = find_table_slot(name);
  if (out != nullptr) {
    /* Stable slots need no claim; provisional slots use the slow path. */
    return (DB_SUCCESS);
  }

  ut_write_lock<> lock(m_tables_mutex);

  auto it = m_tables.find(name);
  if (it == m_tables.end()) {
    std::unique_ptr<db_table> table(ut_new<db_table>());
    if (table == nullptr) {
      return (DB_OUT_OF_MEMORY);
    }

    it = m_tables.emplace(name, std::move(table)).first;
  }

  ++it->second->m_slot_claim_count;
  guard.m_storage = this;
  guard.m_slot_name = &it->first;
  out = it->second.get();

  return (DB_SUCCESS);
}

/** Install a slot without a lifetime claim, for recovery or test setup. */
db_status_t storage::install_table_slot(const std::string &name,
                                        db_table *&out) {
  out = nullptr;
  ut_write_lock<> lock(m_tables_mutex);

  auto it = m_tables.find(name);
  if (it == m_tables.end()) {
    std::unique_ptr<db_table> table(ut_new<db_table>());
    if (table == nullptr) {
      return (DB_OUT_OF_MEMORY);
    }

    it = m_tables.emplace(name, std::move(table)).first;
  }

  /* Installation must not adopt a provisional slot held by a guard. */
  ut_a(it->second->m_slot_claim_count == 0);
  out = it->second.get();

  return (DB_SUCCESS);
}

/** Read an entry while protecting the cache structure, not its contents. */
db_table *storage::find_table_slot(const std::string &name) const {
  ut_read_lock<> lock(m_tables_mutex);

  const auto it = m_tables.find(name);

  if (it == m_tables.end()) {
    return (nullptr);
  }

  db_table *table = it->second.get();

  /* A slot with no claim is installed and stable. A published or dropped
  incarnation must outlive its claims; only a claimed, never-published slot
  takes the slow path that adds another claim. */
  if (table->m_slot_claim_count == 0 || table->exists() ||
      table->generation() != 0) {
    return (table);
  }

  return (nullptr);
}

/** Release one claim; the last release reclaims a never-published slot. */
void storage::release_table_slot(const std::string &name) {
  ut_write_lock<> lock(m_tables_mutex);
  const auto it = m_tables.find(name);
  ut_a(it != m_tables.end());

  db_table &table = *it->second;

  /* Only a guard that took a claim on the slow path releases here. */
  ut_a(table.m_slot_claim_count != 0);

  if (--table.m_slot_claim_count != 0) {
    return;
  }

  /* A declared, published or dropped incarnation outlives its last claim. */
  if (!table.exists() && table.generation() == 0) {
    m_tables.erase(it);
  }

  return;
}

/** Copy table settings and retain immutable schemas from one directory view. */
void storage::collect_tables(std::vector<db_table_info_t> &tables) const {
  tables.clear();
  ut_read_lock<> lock(m_tables_mutex);
  tables.reserve(m_tables.size());
  for (const auto &[name, table] : m_tables) {
    schema_ref_t schema = table->schema();
    if (schema == nullptr && !table->m_declared.load()) {
      continue;
    }

    tables.push_back({name, std::move(schema),
                      table->m_partition_duration_hours,
                      table->m_retention_hours});
  }

  return;
}

/** Reserve a persisted name without inventing a schema.
@param[out] out  permanent slot reserved for the name
@return DB_SUCCESS, DB_CORRUPTION for an existing schema, or an allocation
  error */
db_status_t storage::restore_declared(const std::string &name, db_table *&out) {
  out = nullptr;
  if (const db_status_t err = install_table_slot(name, out); !err.ok()) {
    return (err);
  }

  ut_write_lock<> lock(m_tables_mutex);
  if (out->exists()) {
    return (DB_CORRUPTION);
  }

  out->m_declared.store(true);

  return (DB_SUCCESS);
}

/** Include declarations while excluding unused slots from failed writes. */
void storage::collect_table_names(std::set<std::string> &names) const {
  ut_a(names.empty());
  ut_read_lock<> lock(m_tables_mutex);
  for (const auto &[name, table] : m_tables) {
    if (table->exists()) {
      names.insert(name);
    }
  }

  return;
}

/** Install a recovered schema in an empty table entry.
@param[out] out  permanent slot holding the schema
@return DB_SUCCESS, DB_CORRUPTION for duplicates, or DB_OUT_OF_MEMORY */
db_status_t storage::restore_schema(const schema_t &schema, db_table *&out) {
  out = nullptr;
  if (const db_status_t err = install_table_slot(schema.m_name, out);
      !err.ok()) {
    return (err);
  }

  ut_write_lock<> lock(m_tables_mutex);
  if (out->schema() != nullptr) {
    return (DB_CORRUPTION);
  }

  schema_t *copy = ut_new<schema_t>(schema);
  if (copy == nullptr) {
    return (DB_OUT_OF_MEMORY);
  }

  out->register_schema(schema_ref_t(copy));
  out->publish_latest_schema();

  return (DB_SUCCESS);
}

/** Fix the partition duration on first use, then publish the newest schema. */
void storage::publish_write_schema(db_table &table,
                                   uint32_t default_partition_hours) {
  ut_ad(m_tables_mutex.is_owned());

  if (table.m_partition_duration_hours == 0) {
    table.m_partition_duration_hours = default_partition_hours;
  }

  table.publish_latest_schema();

  return;
}

/** Replay one write into the memtable, publishing any schema it adds. */
db_status_t storage::restore_write(db_table &table, memtable *mt,
                                   batch_seq_t seq, ingest_plan_t &plan,
                                   uint32_t default_partition_hours,
                                   uint64_t &data_bytes) {
  if (const db_status_t err = table.reserve_write(mt, seq, plan, data_bytes);
      !err.ok()) {
    return (err);
  }

  if (!plan.m_new_columns.empty() || table.m_partition_duration_hours == 0) {
    ut_write_lock<> lock(m_tables_mutex);
    publish_write_schema(table, default_partition_hours);
  }

  return (DB_SUCCESS);
}

/* ========================= Table access ============================ */

/** Find the entry before waiting; the cache mutex is released by the lookup. */
db_status_t storage::lock_table(const std::string &name,
                                db_table_lock_mode_t mode,
                                db_table_lock_guard &lock,
                                const query_cancel *cancel,
                                uint32_t timeout_ms) {
  db_table *table = nullptr;
  if (const db_status_t err = acquire_table_slot(name, table, lock);
      !err.ok()) {
    return (err);
  }

  return (lock.acquire(this, *table, mode, cancel, timeout_ms));
}

/** Recheck existence and generation after waiting for the table X lock. */
db_status_t storage::lock_existing_table(const std::string &name,
                                         db_table_lock_guard &lock) {
  if (const db_status_t err = status(); !err.ok()) {
    return (err);
  }

  db_table *table = find_table_slot(name);
  if (table == nullptr) {
    return (db_status_t(DB_INVALID_ARGUMENT,
                        "time-series table does not exist: " + name));
  }

  const uint64_t generation = table->generation();
  if (!table->exists()) {
    return (db_status_t(DB_INVALID_ARGUMENT,
                        "time-series table does not exist: " + name));
  }

  UT_DEBUG_SYNC("db.before_existing_table_lock");
  if (const db_status_t err =
          lock.acquire(this, *table, db_table_lock_mode_t::EXCLUSIVE, nullptr,
                       m_options.m_write_lock_timeout_ms);
      !err.ok()) {
    return (err);
  }

  if (!table->exists() || table->generation() != generation) {
    return (db_status_t(DB_INVALID_ARGUMENT,
                        "table changed while waiting for access: " + name));
  }

  return (DB_SUCCESS);
}

/* ========================== Failure state =========================== */

/** Return DB_FENCED carrying the first fatal failure, or success.
@return DB_SUCCESS or DB_FENCED with the first recorded cause */
db_status_t storage::status() const {
  if (m_fenced.load(std::memory_order_acquire)) {
    return (m_status.with_code(DB_FENCED));
  }
  return (DB_SUCCESS);
}

/** Preserve the first fatal cause and wake background and capacity waiters.
@param[in]  status  failure; later calls preserve the first cause */
void storage::set_status_low(const db_status_t &status) {
  ut_ad(m_write_mutex.is_owned());
  ut_a(!status.ok());

  /* Preserve the first cause; later failures can be its consequences. */
  if (m_status.ok()) {
    m_status = status;
    m_fenced.store(true, std::memory_order_release);

    m_memtable_space_event.set();
    m_flusher_event.set();
  }

  return;
}

/** Record a fatal failure while serializing against new write reservations.
@param[in]  status  failure; later calls preserve the first cause */
void storage::set_status(const db_status_t &status) {
  ut_lock_guard_t lock(m_write_mutex);

  set_status_low(status);

  return;
}

/* ================== Write planning and publication ================== */

/** Maximum bytes selected by a WAL group leader; one write may exceed it. */
#define STORAGE_MAX_WRITE_GROUP_BYTES (1024 * 1024)

/** Context of one write, owned until commit and publication finish. */
class storage::write_context final : private ut_noncopyable {
 private:
  /** Storage coordinates this write with WAL and memtable state. */
  friend class storage;

  /** Retain the write target through planning and group commit. */
  write_context(storage *st, const std::string &name, uint64_t generation)
      : m_storage(st),
        m_table_name(&name),
        m_expected_table_generation(generation) {}

  /** Plan under S; take X to add columns, replanning if the base changed. */
  db_status_t plan();

  /* ==================== Caller-owned write plan ===================== */

  /** Owner, alive until this write returns. */
  storage *const m_storage;

  /** Shared for existing columns, exclusive for schema changes, through
  WAL commit and publication. */
  db_table_lock_guard m_table_lock;

  /** Normalized table name. */
  const std::string *const m_table_name;

  /** Expected table generation, captured before waiting for table access. */
  const uint64_t m_expected_table_generation;

  /** The input points. */
  const ingest_point_t *m_points{nullptr};

  /** Number of input points. */
  uint32_t m_point_count{0};

  /** Earliest input timestamp, kept across capacity waits and replanning. */
  int64_t m_min_time_us{0};

  /** Latest input timestamp, kept across capacity waits and replanning. */
  int64_t m_max_time_us{0};

  /** Validated schema change and owned column batch. */
  ingest_plan_t m_plan;

  /** Encoded WAL record; stays valid until the WAL wait returns. */
  std::string m_payload;

  /* ================= Protected by storage::m_write_mutex ================= */

  /** Column bytes captured when the memtable accepted this batch. */
  uint64_t m_data_bytes{0};

  /** The leader has completed or rejected this write. */
  bool m_done{false};

  /** Completion result, consumed before the write returns. */
  db_status_t m_status;

  /* ============== Internally synchronized notification ============== */

  /** Wakes this writer on completion or when it becomes group leader. */
  ut_event_t m_ready;
};

/** Keep the schema stable while planning and encoding the WAL payload.
@return DB_SUCCESS, or the write validation error; no WAL record is queued
  here */
db_status_t storage::write_context::plan() {
  ut_ad(m_table_lock.table() != nullptr);

  const schema_ref_t schema = m_table_lock.table()->schema();

  if (const db_status_t err = ingest_plan(schema.get(), m_table_name, m_points,
                                          m_point_count, m_plan);
      !err.ok()) {
    return (err);
  }

  if (!m_plan.m_new_columns.empty()) {
    /* Drop S before waiting for X so concurrent creators can progress. */
    db_table &table = *m_table_lock.table();
    m_table_lock.unlock_mode();

    UT_DEBUG_SYNC("db.before_write_schema_lock");

    if (const db_status_t err = m_table_lock.acquire(
            m_storage, table, db_table_lock_mode_t::EXCLUSIVE, nullptr,
            m_storage->m_options.m_write_lock_timeout_ms);
        !err.ok()) {
      return (err);
    }

    if (m_table_lock.table()->generation() != m_expected_table_generation) {
      return (
          db_status_t(DB_INVALID_ARGUMENT,
                      "table changed while planning write: " + *m_table_name));
    }

    /* The plan's column ids are valid while its immutable base is current. */
    const schema_ref_t current = m_table_lock.table()->schema();
    if (current != schema) {
      if (const db_status_t err = ingest_plan(current.get(), m_table_name,
                                              m_points, m_point_count, m_plan);
          !err.ok()) {
        return (err);
      }
    }
  }

  ut_a(m_plan.m_batch.m_table_name == *m_table_name);

  ingest_encode(m_plan, m_payload);
  ut_a(!m_payload.empty());

  return (DB_SUCCESS);
}

/** Reject writes targeting an existing SQL table. */
db_status_t storage::validate_write_table(const std::string &name) {
  bool exists = false;

  if (const db_status_t err = sql_table_exists(name, exists); !err.ok()) {
    return (err);
  }

  if (exists) {
    return (
        db_status_t(DB_INVALID_ARGUMENT,
                    "SQL table cannot receive time-series writes: " + name));
  }

  return (DB_SUCCESS);
}

/** Wake the flusher and wait until the memtable can admit a write. */
db_status_t storage::wait_for_memtable_space() {
  bool waited = false;

  for (;;) {
    const uint64_t signal_count = m_memtable_space_event.reset();

    if (const db_status_t err = status(); !err.ok()) {
      return (err);
    }

    if (m_memtable->has_space()) {
      return (DB_SUCCESS);
    }

    UT_DEBUG_SYNC("db.before_space_wait");

    m_flusher_event.set();

    if (!waited) {
      m_throttled_writes.fetch_add(1, std::memory_order_relaxed);
      waited = true;
    }

    m_memtable_space_event.wait(signal_count);
  }
}

/** Recheck dynamic time policy using the input's already validated bounds. */
db_status_t storage::validate_write_times(const write_context &w) const {
  const uint32_t hours = w.m_table_lock.table()->m_retention_hours.value_or(
      m_options.m_retention_hours);

  const uint32_t future = m_options.m_max_future_skew_seconds;
  if (hours == 0 && future == 0) {
    return (DB_SUCCESS);
  }

  const int64_t now = ut_now_us();
  const int64_t cutoff = now - static_cast<int64_t>(hours) * UT_HOUR_US;
  const int64_t latest = now + static_cast<int64_t>(future) * UT_SECOND_US;
  if ((hours == 0 || w.m_min_time_us >= cutoff) &&
      (future == 0 || w.m_max_time_us <= latest)) {
    return (DB_SUCCESS);
  }

  /* Only a rejected batch walks again, to name the offending point. */
  for (uint32_t p = 0; p < w.m_point_count; ++p) {
    const int64_t time = w.m_points[p].m_time_us;

    if (hours != 0 && time < cutoff) {
      /* Reject points older than the table's current retention window. */
      return (db_status_t(DB_INVALID_ARGUMENT,
                          "point " + std::to_string(p) +
                              " is older than the retention period of " +
                              std::to_string(hours) + " hours"));
    }

    if (future != 0 && time > latest) {
      /* Reject points beyond the configured offset from the database clock. */
      return (db_status_t(DB_INVALID_ARGUMENT,
                          "point " + std::to_string(p) +
                              " exceeds the maximum future offset of " +
                              std::to_string(future) + " seconds"));
    }
  }

  ut_error;
}

/** Allocate the batch before enqueueing it in the database write stream.
Every accepted write must reach commit_write() to complete its queue lifetime.
@return DB_SUCCESS, a validation/allocation error before enqueue, or DB_FENCED
*/
db_status_t storage::reserve_write(write_context &w) {
  ut_lock_guard_t lock(m_write_mutex);

  ut_ad(w.m_table_lock.table() != nullptr);

  if (const db_status_t err = status(); !err.ok()) {
    return (err);
  }

  ut_ad(w.m_plan.m_new_columns.empty() || w.m_table_lock.exclusive());

  if (m_next_seq == UINT64_MAX) {
    return (DB_LIMIT_EXCEEDED);
  }

  db_table *table = w.m_table_lock.table();
  ut_ad(table->m_partition_duration_hours != 0 || w.m_table_lock.exclusive());

  /* Allocate and validate before accepting a record into the WAL queue. */
  if (const db_status_t err = table->reserve_write(m_memtable, m_next_seq,
                                                   w.m_plan, w.m_data_bytes);
      !err.ok()) {
    return (err);
  }

  ++m_next_seq;
  m_writes.push_back(&w);

  return (DB_SUCCESS);
}

/** Complete the selected writes after WAL I/O finishes. */
void storage::complete_writes(size_t count, const db_status_t &status) {
  ut_ad(m_write_mutex.is_owned());
  ut_a(count <= m_writes.size());

  for (size_t i = 0; i < count; ++i) {
    write_context *writer = m_writes.front();
    m_writes.pop_front();

    writer->m_status = status;
    writer->m_done = true;

    writer->m_ready.set();
  }

  return;
}

/** Publish every new schema of the group, then the group's last sequence, as
one snapshot version. */
void storage::publish_write_group(size_t count, batch_seq_t last_seq,
                                  write_counts_t counts) {
  ut_ad(m_write_mutex.is_owned());
  ut_ad(m_snapshot_mutex.is_owned());

  /* Keep catalog readers from observing a partially published group. */
  ut_write_lock<> directory(m_tables_mutex, std::defer_lock);
  for (size_t i = 0; i < count; ++i) {
    const write_context &w = *m_writes[i];
    if (UT_LIKELY(w.m_plan.m_new_columns.empty())) {
      continue;
    }

    ut_ad(w.m_table_lock.exclusive());

    if (!directory.owns_lock()) {
      directory.lock();
    }

    publish_write_schema(*w.m_table_lock.table(),
                         m_catalog.m_partition_duration_hours);
  }

  m_memtable->publish(last_seq);
  update_flush_triggers(counts);

  advance_snapshot_version();

  return;
}

/** Publish or fail the active group after WAL I/O finishes. */
void storage::finish_write_group(size_t count, batch_seq_t last_seq,
                                 db_status_t result, write_counts_t counts) {
  ut_ad(m_write_mutex.is_owned());
  ut_a(m_write_active);
  ut_ad(count > 0 && count <= m_writes.size());
  ut_ad(m_next_seq - m_writes.size() + count - 1 == last_seq);

  if (!result.ok()) {
    /* Even a pre-I/O error leaves reserved sequences that cannot be skipped. */
    set_status_low(result);
  } else if (!m_status.ok()) {
    /* The WAL succeeded after another operation stopped publication. */
    result = m_status.with_code(DB_OUTCOME_UNKNOWN);
  } else {
    publish_write_group(count, last_seq, counts);
  }

  complete_writes(count, result);

  m_write_active = false;

  return;
}

/** Select a bounded queue prefix; a single large write still makes progress.
Queued writes keep the record payloads alive until the group completes. */
batch_seq_t storage::build_write_group(std::vector<wal_record_t> &records,
                                       write_counts_t &counts) {
  ut_ad(m_write_mutex.is_owned());
  ut_a(!m_write_active);
  ut_a(!m_writes.empty());
  ut_a(records.empty());

  size_t bytes = 0;

  for (write_context *next : m_writes) {
    ut_ad(next != nullptr && !next->m_done);

    const size_t record_bytes =
        WAL_RECORD_HEADER_BYTES + next->m_payload.size();
    if (!records.empty() &&
        (bytes >= STORAGE_MAX_WRITE_GROUP_BYTES ||
         record_bytes > STORAGE_MAX_WRITE_GROUP_BYTES - bytes)) {
      break;
    }

    wal_record_t record;
    record.m_payload =
        reinterpret_cast<const unsigned char *>(next->m_payload.data());
    record.m_payload_bytes = next->m_payload.size();
    records.push_back(record);

    bytes += record_bytes;
    counts.m_rows += next->m_point_count;
    counts.m_bytes += next->m_data_bytes;
  }

  ut_ad(!records.empty());

  /* All queued reservations form a consecutive suffix ending at next - 1. */
  return (m_next_seq - m_writes.size());
}

/** Wait for group completion or lead the next WAL group. */
db_status_t storage::commit_write(write_context &w) {
  ut_unique_lock_t lock(m_write_mutex);

  /* Wait until another leader completes this write or it becomes queue head. */
  while (!w.m_done && m_writes.front() != &w) {
    const uint64_t signal_count = w.m_ready.reset();

    lock.unlock();
    w.m_ready.wait(signal_count);
    lock.lock();
  }

  if (!w.m_done) {
    if (const db_status_t err = status(); !err.ok()) {
      /* Fail this queued write without submitting it to the WAL. */
      complete_writes(1, err);
    } else {
      /* This writer is now the leader and selects the next group to commit. */
      std::vector<wal_record_t> records;
      write_counts_t counts;
      const batch_seq_t first_seq = build_write_group(records, counts);

      m_write_active = true;

      /* The leader owns this queue prefix while WAL I/O runs unlocked. */
      lock.unlock();

      UT_DEBUG_SYNC("db.before_wal");

      /* Queue nodes and payloads stay owned until the leader ends I/O. */
      const db_status_t status =
          m_wal->append(first_seq, records.data(), records.size());

      /* Successful WAL groups publish under the snapshot lock. Failures can
      fence the database even while a query is fixing its snapshot. */
      ut_write_lock<> snapshot(m_snapshot_mutex, std::defer_lock);
      if (status.ok()) {
        snapshot.lock();
      }

      lock.lock();

      finish_write_group(records.size(), first_seq + records.size() - 1, status,
                         counts);
    }

    if (!m_writes.empty()) {
      /* Wake the next queue head to submit its group or observe the failure. */
      m_writes.front()->m_ready.set();
    }
  }

  return (w.m_status);
}

/** Validate, reserve, log and publish one batch of points. */
db_status_t storage::write(const std::string &name,
                           uint64_t expected_generation,
                           const ingest_point_t *points, uint32_t n_points) {
  write_context w(this, name, expected_generation);

  UT_DEBUG_SYNC("db.before_write_table_lock");

  /* Allow concurrent writes to existing columns while blocking schema changes.
  If new columns are needed, plan() releases this shared lock and takes an
  exclusive lock. */
  if (const db_status_t err = lock_table(
          *w.m_table_name, db_table_lock_mode_t::SHARED, w.m_table_lock,
          nullptr, m_options.m_write_lock_timeout_ms);
      !err.ok()) {
    return (err);
  }

  if (w.m_table_lock.table()->generation() != w.m_expected_table_generation) {
    /* Reject the write if its table was dropped while waiting for the lock. */
    return (db_status_t(
        DB_INVALID_ARGUMENT,
        "table changed while waiting for write: " + *w.m_table_name));
  }

  /* Reject SQL tables before waiting for memtable capacity. */
  if (w.m_table_lock.table()->schema() == nullptr) {
    if (const db_status_t err = validate_write_table(*w.m_table_name);
        !err.ok()) {
      return (err);
    }
  }

  /* Validate once; later policy checks reuse the cached time bounds. */
  w.m_points = points;
  w.m_point_count = n_points;
  if (const db_status_t err = ingest_validate_times(
          points, n_points, w.m_min_time_us, w.m_max_time_us);
      !err.ok()) {
    return (err);
  }

  /* Reject stale input before capacity waits or a possible S-to-X upgrade. */
  if (const db_status_t err = validate_write_times(w); !err.ok()) {
    return (err);
  }

  /* Wait for flush progress to free capacity before preparing this write. */
  if (const db_status_t err = wait_for_memtable_space(); !err.ok()) {
    return (err);
  }

  /* Schema changes take X here, before acquiring the global write lock. */
  if (const db_status_t err = w.plan(); !err.ok()) {
    return (err);
  }

  /* plan() may upgrade the table lock; read the final policy after it does. */
  if (const db_status_t err = validate_write_times(w); !err.ok()) {
    return (err);
  }

  UT_DEBUG_SYNC("db.before_reserve_write");

  if (const db_status_t err = reserve_write(w); !err.ok()) {
    return (err);
  }

  /* The group leader releases m_write_mutex during WAL I/O. */
  return (commit_write(w));
}

/* ================= Flush and background maintenance ================= */

/** Start the database's background maintenance thread. */
db_status_t storage::start_flusher() {
  if (pthread_create(&m_flusher_thread, nullptr, storage::flusher_main, this) !=
      0) {
    return (db_status_t(DB_ERROR, "cannot start the background flush thread"));
  }

  m_flusher_started = true;

  return (DB_SUCCESS);
}

/** Stop background work before releasing its resources. */
void storage::stop_flusher() {
  if (!m_flusher_started) {
    return;
  }

  m_flusher_stop_requested.store(true, std::memory_order_relaxed);
  m_flusher_event.set();

  pthread_join(m_flusher_thread, nullptr);
  m_flusher_started = false;
}

/** Remove WAL files covered by the committed storage boundary. */
db_status_t storage::purge_wal() {
  ut_lock_guard_t lock(m_flush_mutex);

  if (const db_status_t err = status(); !err.ok()) {
    return (err);
  }

  return (m_wal->purge(m_catalog.m_flushed_seq));
}

/** Store visible writes and retire their memtable entries. */
db_status_t storage::flush_low(flush_info_t &info) {
  ut_ad(m_flush_mutex.is_owned());

  if (const db_status_t err = status(); !err.ok()) {
    return (err);
  }

  /* Later publications belong to the next flush. The flush mutex keeps this
  prefix alive until it is committed and retired. */
  std::vector<const batch_t *> entries;
  const batch_seq_t base_seq = m_memtable->collect_unflushed(entries);

  /* The memtable and the storage must agree on F. */
  ut_a(base_seq == m_catalog.m_flushed_seq);

  if (!entries.empty()) {
    /* Make the WAL prefix durable before DuckDB can durably advance F. With WAL
    sync on this is still needed: writes recovered from the WAL may never have
    been synced. */
    if (const db_status_t err = m_wal->sync(); !err.ok()) {
      /* Uncertain WAL durability requires stopping writes and publication. */
      const db_status_t status =
          err.with_context("cannot sync WAL before flush");

      set_status(status);

      return (status);
    }

    std::vector<storage_write_t> writes;
    writes.resize(entries.size());

    uint64_t rows = 0;
    const batch_t *previous = nullptr;
    const schema_t *schema = nullptr;

    for (size_t i = 0; i < entries.size(); ++i) {
      const batch_t *batch = entries[i];

      if (previous == nullptr ||
          batch->m_schema_version != previous->m_schema_version ||
          batch->m_table_name != previous->m_table_name) {
        const db_table *table = find_table(batch->m_table_name);
        ut_a(table != nullptr);

        const schema_ref_t version = table->schema(batch->m_schema_version);
        ut_a(version != nullptr);
        /* DROP waits for m_flush_mutex before clearing schema versions. */
        schema = version.get();
      }

      writes[i] = {batch, schema};

      previous = batch;
      rows += batch->m_row_count;
    }

    storage_catalog_t next;
    if (const db_status_t err =
            prepare_append(base_seq, writes.data(), writes.size(), next);
        !err.ok()) {
      if (err.code() != DB_OUT_OF_MEMORY) {
        set_status(err);
      }

      return (err);
    }

    ut_write_lock<> snapshot(m_snapshot_mutex);

    /* Invalidate optimistic readers before DuckDB can expose the new prefix.
    Later writes may publish while the flush mutex keeps this prefix fixed. */
    m_flush_committing = true;
    advance_snapshot_version();
    snapshot.unlock();

    UT_DEBUG_SYNC("storage.append.committing");

    const db_status_t committed = m_session.commit();
    if (!committed.ok()) {
      set_status(committed);
    }

    UT_DEBUG_SYNC("storage.append.before_publish");

    snapshot.lock();

    m_flush_committing = false;
    if (!committed.ok()) {
      return (committed);
    }

    publish_append(next);

    const batch_seq_t flushed_seq = base_seq + entries.size();
    ut_a(m_catalog.m_flushed_seq == flushed_seq);

    /* Save the flush result before retire() can free the entries. */
    info.m_rows = rows;
    info.m_writes = entries.size();

    /* Mark these writes as stored; reclaim batches not needed by snapshots. */
    m_memtable->retire(flushed_seq);

    advance_snapshot_version();
  }

  return (DB_SUCCESS);
}

/** Store the visible, unflushed prefix in DuckDB and retire it. */
db_status_t storage::flush(flush_info_t &info) {
  info = {};

  ut_lock_guard_t flush(m_flush_mutex);

  if (const db_status_t err = status(); !err.ok()) {
    return (err);
  }

  /* Drain the scheduling hints before collecting visible writes. A racing write
  can leave a hint for the next flush even if this flush includes its batch. */
  const auto deadline = m_pending_flush.m_deadline.exchange(
      std::chrono::steady_clock::time_point::max(), std::memory_order_relaxed);

  const write_counts_t collected{
      m_pending_flush.m_rows.exchange(0, std::memory_order_relaxed),
      m_pending_flush.m_bytes.exchange(0, std::memory_order_relaxed)};

  const db_status_t err = flush_low(info);
  if (err.code() == DB_OUT_OF_MEMORY) {
    /* The transaction rolled back. Preserve the original age and counts
    together with any writes published while this flush was in flight. */
    update_flush_triggers(collected, deadline);
  } else if (info.m_writes > 0) {
    /* An empty flush freed no capacity for waiting writers. */
    m_memtable_space_event.set();
  }

  return (err);
}

/** Drop the stored partitions whose hours have all passed the retention period,
measured back from a given time. */
db_status_t storage::expire(int64_t now_us) {
  ut_lock_guard_t flush(m_flush_mutex);

  if (const db_status_t err = status(); !err.ok()) {
    return (err);
  }

  /* Partitions ending on or before this hour hold only expired times. */
  std::vector<storage_partition_key_t> expired_partitions;
  collect_expired_partitions(now_us, m_options.m_retention_hours,
                             expired_partitions);

  return (expire_partitions(expired_partitions));
}

/** Wait for a wakeup; during OOM backoff, only close may end the wait early. */
bool storage::flusher_wait(bool backoff) {
  using clock = std::chrono::steady_clock;

  const auto deadline =
      clock::now() + std::chrono::milliseconds(m_options.m_flush_interval_ms);

  const auto next_wake = [&] {
    if (backoff) {
      return (deadline);
    }
    /* The oldest pending write can fall due before the next tick. */
    const auto due = m_pending_flush.m_deadline.load(std::memory_order_relaxed);
    return (std::min(deadline, due));
  };

  for (;;) {
    /* Consume a retained notification even when the deadline is already due. */
    const auto wake = next_wake();
    const auto now = clock::now();
    const auto now_to_wake = wake > now ? wake - now : clock::duration::zero();
    const bool signaled = m_flusher_event.wait_for(now_to_wake);
    if (signaled) {
      m_flusher_event.reset();
    }

    if (m_flusher_stop_requested.load(std::memory_order_relaxed)) {
      return (false);
    }

    if ((!backoff && signaled) || clock::now() >= next_wake()) {
      return (true);
    }
  }
}

/** Accumulate a task failure in the background diagnostic.
@param[in,out] result     accumulated errors from this round
@param[in]     task_name  name of the failed task
@param[in]     status     outcome of the task */
static void storage_append_background_error(db_status_t &result,
                                            const char *task_name,
                                            const db_status_t &status) {
  if (status.ok() || status.code() == DB_FENCED) {
    return;
  }

  const db_status_t failure = status.with_context(task_name);
  if (result.ok()) {
    result = failure;

    return;
  }

  result =
      db_status_t(result.code(), result.message() + "; " + failure.message());

  return;
}

/** Run background maintenance and retain the pass's failures. */
db_status_t storage::flusher_run() {
  db_status_t background_error;

  flush_info_t flush_info;
  const db_status_t flush_status = flush(flush_info);

  storage_append_background_error(background_error, "flush", flush_status);

  if (flush_status.ok()) {
    /* Stored writes no longer need their WAL files for recovery. */
    const db_status_t purge_status = purge_wal();
    storage_append_background_error(background_error, "WAL cleanup",
                                    purge_status);
  }

  /* Recoverable failures leave no storage transaction active. */
  if (status().ok()) {
    const db_status_t expiry_status = expire(ut_now_us());
    storage_append_background_error(background_error, "expire", expiry_status);
  }

  /* I/O is finished; lock only to update shared counters and the last error. */
  if (flush_info.m_writes == 0 && background_error.ok()) {
    return (flush_status);
  }

  ut_write_lock<> lock(m_snapshot_mutex);

  /* An expiry failure does not undo the completed flush. */
  if (flush_info.m_writes > 0) {
    m_stats.m_background_flushes++;
  }

  if (!background_error.ok()) {
    m_stats.m_background_errors++;

    m_last_background_error = std::move(background_error);
  }

  return (flush_status);
}

/** Run maintenance when its interval elapses or a writer wakes the thread. */
void *storage::flusher_main(void *arg) {
  storage &st = *static_cast<storage *>(arg);

  bool backoff = false;
  while (st.flusher_wait(backoff)) {
    /* Stop on fatal failures; a rolled-back flush OOM does not fence the db. */
    if (!st.status().ok()) {
      break;
    }

    backoff = st.flusher_run().code() == DB_OUT_OF_MEMORY;
  }

  return (nullptr);
}

/** Read the message of the latest background failure. */
db_status_t storage::background_status() {
  ut_read_lock<> lock(m_snapshot_mutex);

  return (m_last_background_error);
}

/** Collect database counters with their owning locks held. */
void storage::stats(stats_t &stats) {
  {
    ut_read_lock<> lock(m_snapshot_mutex);
    stats = m_stats;
  }

  stats.m_throttled_writes = m_throttled_writes.load(std::memory_order_relaxed);
  stats.m_duckdb_memory_limit_bytes = memory_limit_bytes();
  stats.m_duckdb_threads = threads();

  memtable::stats_t mt_stats;
  m_memtable->stats(mt_stats);
  stats.m_flushed_seq = mt_stats.m_flushed_seq;
  stats.m_visible_seq = mt_stats.m_visible_seq;
  stats.m_memtable_bytes = mt_stats.m_live_bytes;

  wal::stats_t log;
  m_wal->stats(log);
  stats.m_wal_file_count = log.m_file_count;

  return;
}

/* ============================ Snapshots ============================= */

/** Copy the stored partitions overlapping the query and retention window. */
static void storage_copy_partitions(const storage_table_t &stored,
                                    const query_range_t &range,
                                    query_table_t &table) {
  const int64_t start = std::max(range.m_start_time_us, table.m_cutoff_us);
  if (start > range.m_end_time_us) {
    return;
  }

  const auto &parts = stored.m_partitions;
  auto first = parts.begin();
  if (start != INT64_MIN) {
    /* Include the partition containing start, even if it begins earlier. */
    first = parts.lower_bound(storage_partition_start_hour(
        ut_utc_hour(start), stored.m_partition_duration_hours));
  }

  const auto end = range.m_end_time_us == INT64_MAX
                       ? parts.end()
                       : parts.upper_bound(ut_utc_hour(range.m_end_time_us));
  if (first == parts.begin() && end == parts.end()) {
    table.m_partitions.reserve(parts.size());
  }
  for (auto it = first; it != end; ++it) {
    table.m_partitions.push_back(it->second);
  }
}

/** Build what a query sees from the stored catalog at F and the pinned
memtable snapshot of writes after F. */
bool storage::build_query_tables(const std::vector<std::string> &names,
                                 const query_ranges_t &ranges,
                                 const memtable::snapshot_t &pin,
                                 query_snapshot_t &snapshot) {
  ut_ad(m_snapshot_mutex.is_owned_shared());
  ut_ad(pin.m_memtable == m_memtable);
  ut_ad(pin.m_flushed_seq <= pin.m_visible_seq);

  std::map<std::string, schema_version_t> versions;
  m_memtable->schema_versions(pin, names, versions);

  /* One fixed now gives every table in the query a consistent cutoff. */
  const int64_t now_us = ut_now_us();

  for (const std::string &name : names) {
    const auto stored = m_catalog.m_time_series_tables.find(name);

    const auto version = versions.find(name);
    if (stored == m_catalog.m_time_series_tables.end() &&
        version == versions.end()) {
      continue;
    }

    query_table_t &table = snapshot.m_tables[name];
    const db_table *source = find_table(name);
    ut_a(source != nullptr);

    const uint32_t retention =
        source->m_retention_hours.value_or(m_options.m_retention_hours);
    if (retention != 0) {
      table.m_cutoff_us = now_us - static_cast<int64_t>(retention) * UT_HOUR_US;
    }

    const schema_t *schema = nullptr;
    table.m_partition_duration_hours = m_catalog.m_partition_duration_hours;

    if (stored != m_catalog.m_time_series_tables.end()) {
      const storage_table_t &physical = stored->second;
      schema = &physical.m_schema;

      table.m_partition_duration_hours = physical.m_partition_duration_hours;
      const auto range = ranges.find(name);
      storage_copy_partitions(
          physical, range == ranges.end() ? query_range_t{} : range->second,
          table);
    }

    schema_ref_t hot_schema;
    if (version != versions.end()) {
      hot_schema = source->schema(version->second);
      ut_a(hot_schema != nullptr);

      table.m_memtable_snapshot = &pin;
      if (schema == nullptr ||
          hot_schema->m_columns.size() > schema->m_columns.size()) {
        schema = hot_schema.get();
      }
    }

    ut_a(schema != nullptr);
    table.m_schema = *schema;
  }

  return (!versions.empty());
}

/** Wait for a publication lock without delaying a cancelled query.
Write publication holds the lock for microseconds, so retries start by
yielding; sleeps double up to 2 ms for long holders such as a flush commit,
which bounds how late a cancellation is seen. */
template <class Lock>
static bool storage_snapshot_lock(Lock &lock, const query_cancel *cancel) {
  if (cancel == nullptr) {
    lock.lock();

    return (true);
  }

  /* Retries that only yield before sleeping. */
  constexpr unsigned yield_retries = 16;
  constexpr std::chrono::microseconds first_wait(50);
  constexpr std::chrono::microseconds max_wait(2000);

  std::chrono::microseconds wait = first_wait;

  for (unsigned retry = 0; !cancel->requested(); ++retry) {
    if (lock.try_lock()) {
      return (!cancel->requested());
    }

    if (retry < yield_retries) {
      std::this_thread::yield();
      continue;
    }

    std::this_thread::sleep_for(wait);
    wait = std::min(wait * 2, max_wait);
  }

  return (false);
}

/** Match the DuckDB transaction to a stable version of the PulseTen view. */
db_status_t storage::take_snapshot(duckdb_connection conn,
                                   const std::vector<std::string> &names,
                                   const query_ranges_t &ranges,
                                   memtable::snapshot_t &pin,
                                   query_snapshot_t &snapshot,
                                   const query_cancel *cancel) {
  unsigned attempts_left = 2;
  pt_duckdb_session session(conn);

  for (;;) {
    /* Under sustained publication, exclude storage writers before fixing the
    snapshot. An open flush transaction could otherwise be waiting to commit
    while FORCE CHECKPOINT holds DuckDB's transaction-start lock. */
    ut_unique_lock_t flush(m_flush_mutex, std::defer_lock);

    if (attempts_left == 0) {
      UT_DEBUG_SYNC("db.before_snapshot_flush_lock");

      if (!storage_snapshot_lock(flush, cancel)) {
        return (DB_INTERRUPTED);
      }
    }

    ut_read_lock<> lock(m_snapshot_mutex, std::defer_lock);
    if (!storage_snapshot_lock(lock, cancel)) {
      return (DB_INTERRUPTED);
    }

    if (const db_status_t err = status(); !err.ok()) {
      return (err);
    }

    if (m_flush_committing) {
      /* Release snapshot S before waiting for the flush to publish or fence. */
      attempts_left = 0;
      continue;
    }

    const uint64_t version = m_snapshot_version;
    if (!flush.owns_lock()) {
      --attempts_left;
      lock.unlock();

      UT_DEBUG_SYNC("db.before_snapshot_transaction");
    }

    if (const db_status_t err = session.begin(); !err.ok()) {
      return (err);
    }

    storage_catalog_t state;
    storage_catalog_reader reader(conn, state);
    /* The first read starts the underlying DuckDB transaction. */
    if (const db_status_t err = reader.read_state(); !err.ok()) {
      return (err);
    }

    if (!lock.owns_lock()) {
      UT_DEBUG_SYNC("db.after_snapshot_transaction");

      if (!storage_snapshot_lock(lock, cancel)) {
        return (DB_INTERRUPTED);
      }

      if (const db_status_t err = status(); !err.ok()) {
        return (err);
      }
    }

    if (version != m_snapshot_version) {
      lock.unlock();

      /* Retry on the same connection and keep the caller's table locks. */
      if (const db_status_t err = pt_duckdb_exec(conn, "ROLLBACK"); !err.ok()) {
        return (err);
      }

      continue;
    }

    if (m_catalog.m_flushed_seq != state.m_flushed_seq) {
      return (
          db_status_t(DB_CORRUPTION,
                      "flushed_seq in the file differs from the open state"));
    }

    /* A query without time-series tables needs no memtable pin. */
    if (names.empty()) {
      return (DB_SUCCESS);
    }

    m_memtable->pin_snapshot(pin);
    ut_ad(pin.m_flushed_seq == state.m_flushed_seq);
    UT_DEBUG_SYNC("db.after_snapshot_pin");

    if (!build_query_tables(names, ranges, pin, snapshot)) {
      m_memtable->release_snapshot(pin);
    }

    return (DB_SUCCESS);
  }
}

/** Release a cursor's memtable pin after its statement has stopped. */
void storage::release_snapshot(memtable::snapshot_t &pin) {
  m_memtable->release_snapshot(pin);
}
