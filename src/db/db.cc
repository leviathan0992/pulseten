/*-------------------------------------------------------------------------
 *
 * Copyright (c) 2026, The PulseTen Authors
 * SPDX-License-Identifier: Apache-2.0
 *
 * db.cc
 *    Database lifecycle, namespace coordination and SQL execution.
 *
 *-------------------------------------------------------------------------
 */

#include "db.h"

#include <algorithm>
#include <chrono>
#include <mutex>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include <duckdb.h>

#include "db_schema.h"
#include "db_table.h"
#include "ingest.h"
#include "memtable.h"
#include "os_file.h"
#include "pt_duckdb.h"
#include "query.h"
#include "storage.h"
#include "ut.h"

/* ====================== Database lifecycle ====================== */

/** Check recovered time-series names against SQL tables. */
db_status_t db::validate_table_names() {
  std::set<std::string> sql_tables;
  if (const db_status_t err = m_storage->read_sql_tables(sql_tables);
      !err.ok()) {
    return (err);
  }

  std::set<std::string> names;
  m_storage->collect_table_names(names);
  for (const std::string &name : names) {
    if (sql_tables.count(name) != 0) {
      return (db_status_t(
          DB_CORRUPTION,
          "SQL table conflicts with a recovered time-series table: " + name));
    }
  }

  return (DB_SUCCESS);
}

/** Open resources in order; db_open() cleans up every failure. */
db_status_t db::open(const char *dir, const db::options_t &options) {
  if (dir == nullptr || dir[0] == '\0') {
    return (db_status_t(DB_INVALID_ARGUMENT, "dir must be a path"));
  }

  if (const db_status_t err = options.validate(); !err.ok()) {
    return (err);
  }

  if (options.m_create_if_missing) {
    /* Make the directory entry durable before initializing a database. */
    if (const db_status_t err = os_dir_create(dir); !err.ok()) {
      return (err.with_context("cannot prepare database directory '" +
                               std::string(dir) + "'"));
    }
  }

  /* Exclude other instances before opening storage or WAL files. */
  std::string directory;
  bool initialize_catalog = false;
  if (const db_status_t err = m_directory.open(dir, options.m_create_if_missing,
                                               directory, initialize_catalog);
      !err.ok()) {
    return (err);
  }

  dir = directory.c_str();

  UT_DEBUG_SYNC("db.after_prepare_open");

  /* The database owns storage throughout initialization and failure cleanup. */
  m_storage = ut_new<storage>();
  if (m_storage == nullptr) {
    return (DB_OUT_OF_MEMORY);
  }

  if (const db_status_t err = m_storage->initialize(
          dir, options.m_partition_duration_hours,
          options.m_duckdb_memory_limit_bytes, options.m_duckdb_threads,
          options.m_wal_sync, initialize_catalog);
      !err.ok()) {
    return (err);
  }

  UT_DEBUG_SYNC("db.after_open_storage");

  const storage::runtime_options_t runtime_options{
      .m_memtable_limit_bytes = options.m_memtable_limit_bytes,
      .m_flush_threshold_bytes = options.flush_threshold_bytes(),
      .m_wal_file_size_bytes = options.m_wal_file_size_bytes,
      .m_flush_interval_ms = options.m_flush_interval_ms,
      .m_write_lock_timeout_ms = options.m_write_lock_timeout_ms,
      .m_retention_hours = options.m_retention_hours,
      .m_max_future_skew_seconds = options.m_max_future_skew_seconds,
      .m_wal_sync = options.m_wal_sync,
  };
  if (const db_status_t err = m_storage->recover(dir, runtime_options);
      !err.ok()) {
    return (err);
  }

  /* Validate table names after replay has recovered all changes. */
  if (const db_status_t err = validate_table_names(); !err.ok()) {
    return (err);
  }

  /* Resolve time-series SQL sources to stored partitions and memtable rows. */
  if (const db_status_t err = query_init(m_storage->connection()); !err.ok()) {
    return (err);
  }

  /* Start background work only after recovery and query setup are complete. */
  return (m_storage->start_flusher());
}

/** Compute ceil(limit * percent / 100) without overflowing the product. */
uint64_t db::options_t::flush_threshold_bytes() const {
  ut_ad(m_memtable_flush_percent >= 1 && m_memtable_flush_percent <= 100);
  const uint64_t limit = m_memtable_limit_bytes;
  const uint32_t percent = m_memtable_flush_percent;
  return ((limit / 100) * percent + ((limit % 100) * percent + 99) / 100);
}

/** Check settings before opening any database resource. */
db_status_t db::options_t::validate() const {
  if (m_duckdb_threads > PT_DUCKDB_MAX_THREADS) {
    return (db_status_t(DB_INVALID_ARGUMENT,
                        "DuckDB threads must be at most " +
                            std::to_string(PT_DUCKDB_MAX_THREADS)));
  }

  if (m_duckdb_memory_limit_bytes > PT_DUCKDB_MAX_MEMORY_LIMIT_BYTES) {
    return (db_status_t(DB_INVALID_ARGUMENT,
                        "DuckDB memory limit must be at most 2^53 bytes"));
  }

  if (m_memtable_flush_percent == 0 || m_memtable_flush_percent > 100) {
    return (db_status_t(DB_INVALID_ARGUMENT,
                        "memtable flush percent must be from 1 to 100"));
  }

  if (m_flush_interval_ms == 0) {
    return (db_status_t(DB_INVALID_ARGUMENT,
                        "background flush interval must be greater than zero"));
  }

  /* Longer periods exceed the supported time range and could overflow the
  retention cutoff. */
  if (m_retention_hours > STORAGE_MAX_RETENTION_HOURS) {
    return (db_status_t(DB_INVALID_ARGUMENT,
                        "retention period must be at most " +
                            std::to_string(STORAGE_MAX_RETENTION_HOURS) +
                            " hours"));
  }

  if (m_partition_duration_hours < 1 ||
      m_partition_duration_hours > STORAGE_MAX_PARTITION_HOURS) {
    return (db_status_t(DB_INVALID_ARGUMENT,
                        "partition duration must be 1 to " +
                            std::to_string(STORAGE_MAX_PARTITION_HOURS) +
                            " hours"));
  }

  return (DB_SUCCESS);
}

/** Allocate a database and open it; a failed open destroys the instance. */
db_status_t db_open(const char *dir, const db::options_t *options, db **out) {
  *out = nullptr;

  const db::options_t user_options =
      options != nullptr ? *options : db::options_t();

  db *database = ut_new<db>();
  if (database == nullptr) {
    return (DB_OUT_OF_MEMORY);
  }

  if (const db_status_t err = database->open(dir, user_options); !err.ok()) {
    /* Release every resource acquired before the open failed. */
    db_close(database);

    return (err);
  }

  *out = database;

  return (DB_SUCCESS);
}

/** Drop by path only after every database handle has closed. */
db_status_t db_drop_database(const char *dir) {
  return (db_directory::drop(dir));
}

/** Stop the flusher, release data resources, then drop the directory lock. */
void db::close() {
  storage::destroy(m_storage);
  m_storage = nullptr;

  m_directory.close();

  return;
}

/** Release a database's resources and destroy its instance. */
void db_close(db *database) {
  if (database == nullptr) {
    return;
  }

  ut_delete(database);

  return;
}

/** Destroy an instance through the same shutdown path as explicit close. */
db::~db() {
  close();
}

/** Copy coherent settings and the newest schema for every visible slot. */
void db::collect_tables(std::vector<db_table_info_t> &tables) {
  m_storage->collect_tables(tables);
}

/** Declare a name and policy durably; the first write supplies the schema. */
db_status_t db::create_table(const std::string &input,
                             const create_table_options_t &options) {
  std::string name;
  if (const db_status_t err =
          schema_normalize_table_name(input.data(), input.size(), name);
      !err.ok()) {
    return (err);
  }

  const uint32_t hours = options.m_partition_duration_hours != 0
                             ? options.m_partition_duration_hours
                             : m_storage->partition_duration_hours();
  if (hours > STORAGE_MAX_PARTITION_HOURS ||
      options.m_retention_hours.value_or(0) > STORAGE_MAX_RETENTION_HOURS) {
    return (
        db_status_t(DB_INVALID_ARGUMENT,
                    "table partition or retention hours exceed the maximum"));
  }

  /* Exclude SQL DDL, then serialize this name with first writes. */
  if (const db_status_t err = lock_namespace(false, nullptr); !err.ok()) {
    return (err);
  }

  ut_read_lock<ut_rwlock> names(m_namespace_lock, std::adopt_lock);

  /* Reject a known name before waiting; X rechecks it below. */
  const db_table *table_entry = m_storage->find_table(name);
  if (table_entry != nullptr && table_entry->exists()) {
    return (db_status_t(DB_INVALID_ARGUMENT,
                        "time-series table already exists: " + name));
  }

  db_table_lock_guard lock;
  if (const db_status_t err =
          m_storage->lock_table(name, db_table_lock_mode_t::EXCLUSIVE, lock,
                                nullptr, m_storage->write_lock_timeout_ms());
      !err.ok()) {
    return (err);
  }

  db_table *table = lock.table();
  if (table->exists()) {
    return (db_status_t(DB_INVALID_ARGUMENT,
                        "time-series table already exists: " + name));
  }

  bool is_sql_table = false;
  if (const db_status_t err = m_storage->sql_table_exists(name, is_sql_table);
      !err.ok()) {
    return (err);
  }

  if (is_sql_table) {
    return (
        db_status_t(DB_INVALID_ARGUMENT, "SQL table already exists: " + name));
  }

  return (
      m_storage->create_table(name, hours, options.m_retention_hours, *table));
}

/** Flush the table first, so WAL replay cannot revive it after the drop. */
db_status_t db::drop_table(const std::string &input) {
  std::string name;
  if (const db_status_t err =
          schema_normalize_table_name(input.data(), input.size(), name);
      !err.ok()) {
    return (err);
  }

  if (const db_status_t err = lock_namespace(false, nullptr); !err.ok()) {
    return (err);
  }

  ut_read_lock<ut_rwlock> names(m_namespace_lock, std::adopt_lock);

  db_table_lock_guard lock;
  if (const db_status_t err = m_storage->lock_existing_table(name, lock);
      !err.ok()) {
    return (err);
  }

  db_table *table = lock.table();
  if (table->generation() == UINT64_MAX) {
    return (db_status_t(DB_LIMIT_EXCEEDED, "table generation exhausted"));
  }

  /* Store every row of this incarnation. Table X keeps new writes out until
  the drop commits, so WAL replay will skip the old incarnation. */
  flush_info_t flushed{};
  if (const db_status_t stored = flush(flushed); !stored.ok()) {
    return (stored);
  }

  UT_DEBUG_SYNC("db.before_drop_table");

  return (m_storage->drop_table(name, *table));
}

/** Replace retention atomically without flushing accepted writes. */
db_status_t db::set_table_options(const std::string &input,
                                  const table_options_t &options) {
  std::string name;
  if (const db_status_t err =
          schema_normalize_table_name(input.data(), input.size(), name);
      !err.ok()) {
    return (err);
  }

  if (options.m_retention_hours.value_or(0) > STORAGE_MAX_RETENTION_HOURS) {
    return (db_status_t(DB_INVALID_ARGUMENT,
                        "table retention exceeds the maximum hours"));
  }

  db_table_lock_guard lock;
  if (const db_status_t err = m_storage->lock_existing_table(name, lock);
      !err.ok()) {
    return (err);
  }

  return (m_storage->set_table_options(name, options.m_retention_hours,
                                       *lock.table()));
}

/** Coordinate name resolution before handing the write to storage. */
db_status_t db::write(const char *table_name, size_t table_name_length,
                      const ingest_point_t *points, uint32_t n_points) {
  std::string name;
  if (const db_status_t err =
          schema_normalize_table_name(table_name, table_name_length, name);
      !err.ok()) {
    return (err.with_context("invalid table name"));
  }

  /* Reject a stopped database before creating table state or locking. */
  if (const db_status_t err = m_storage->status(); !err.ok()) {
    return (err);
  }

  ut_read_lock<ut_rwlock> namespace_lock(m_namespace_lock, std::defer_lock);

  const db_table *table = m_storage->find_table(name);
  const uint64_t generation = table == nullptr ? 0 : table->generation();

  if (table == nullptr || table->schema() == nullptr) {
    if (const db_status_t err = lock_namespace(false, nullptr); !err.ok()) {
      return (err);
    }

    namespace_lock = ut_read_lock<ut_rwlock>(m_namespace_lock, std::adopt_lock);
  }

  return (m_storage->write(name, generation, points, n_points));
}

/** Flush the writes visible when storage selects the batch prefix. */
db_status_t db::flush(flush_info_t &info) {
  return (m_storage->flush(info));
}

/** Read the message of the latest background failure. */
db_status_t db::background_status() {
  return (m_storage->background_status());
}

/** Read database counters. */
void db::stats(stats_t &stats) {
  m_storage->stats(stats);
}

/* ====================== Queries and snapshots ======================= */

/** Pass SQL to DuckDB and close the connection after execution. */
db_status_t db::exec(const std::string &sql, query_cancel *cancel,
                     query_params_t params) {
  if (const db_status_t err = m_storage->status(); !err.ok()) {
    return (err);
  }

  /* Prevent SQL and time-series tables from claiming the same name. */
  ut_write_lock<ut_rwlock> namespace_lock(m_namespace_lock, std::defer_lock);

  query_command command(std::move(params));
  if (const db_status_t err = command.init(m_storage->database(), sql, cancel);
      !err.ok()) {
    return (err);
  }

  if (command.changes_namespace()) {
    if (const db_status_t err = lock_namespace(true, cancel); !err.ok()) {
      return (err);
    }

    namespace_lock =
        ut_write_lock<ut_rwlock>(m_namespace_lock, std::adopt_lock);
  }

  /* Collect time-series table names for SQL validation. */
  std::set<std::string> names;
  m_storage->collect_table_names(names);

  return (command.execute(names));
}

/** Serialize namespace changes without making cancellation wait for SQL. */
db_status_t db::lock_namespace(bool exclusive, const query_cancel *cancel) {
  db_status_t err;

  const uint32_t timeout_ms = m_storage->write_lock_timeout_ms();
  const std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);

  const auto allowed = [&] {
    if (cancel != nullptr && cancel->requested()) {
      err = DB_INTERRUPTED;
    } else {
      err = m_storage->status();
    }

    if (err.ok() && !exclusive && timeout_ms != 0 &&
        std::chrono::steady_clock::now() >= deadline) {
      err = db_status_t(DB_LOCK_TIMEOUT,
                        "namespace lock wait exceeded the write deadline");
    }

    return (err.ok());
  };

  const bool acquired = exclusive ? m_namespace_lock.lock_while(allowed)
                                  : m_namespace_lock.lock_shared_while(allowed);
  ut_a(acquired == err.ok());

  return (err);
}

/** Request interruption of an active cursor. */
void db_cursor::interrupt() {
  m_query->interrupt();

  return;
}

/** Stop a query and release its transaction, snapshot and table locks. */
void db_cursor::close() {
  /* Stop cancellation requests before releasing any connection resources. */
  if (m_cancel != nullptr) {
    m_cancel->detach();
    m_cancel = nullptr;
  }

  /* The statement stops before the snapshot it reads goes away. */
  query_cursor::destroy(m_query);

  /* Disconnect rolls back the read transaction. Do not run fresh SQL here:
  an application global may close its cursor during process teardown. */
  if (m_connection != nullptr) {
    duckdb_disconnect(&m_connection);
  }

  /* An empty snapshot is safe to release, including after an open failure. */
  if (m_storage != nullptr) {
    m_storage->release_snapshot(m_memtable_snapshot);
  }

  m_query = nullptr;
  while (!m_table_locks.empty()) {
    m_table_locks.pop_back();
  }

  return;
}

/** Release the cursor's query, snapshot and connection. */
db_cursor::~db_cursor() {
  close();
}

/** Delete an allocated cursor; NULL is accepted. */
void db_cursor::destroy(db_cursor *cursor) {
  ut_delete(cursor);

  return;
}

/** Allocate a cursor, releasing partial initialization on failure. */
db_status_t db::create_cursor(db_cursor **out, query_cancel *cancel) {
  *out = nullptr;

  if (cancel != nullptr && cancel->requested()) {
    return (DB_INTERRUPTED);
  }

  db_cursor *cursor = ut_new<db_cursor>();
  if (cursor == nullptr) {
    return (DB_OUT_OF_MEMORY);
  }

  cursor->m_storage = m_storage;

  if (duckdb_connect(m_storage->database(), &cursor->m_connection) !=
      DuckDBSuccess) {
    cursor->m_connection = nullptr;
    ut_delete(cursor);

    return (db_status_t(DB_ERROR, "cannot connect to DuckDB"));
  }

  cursor->m_cancel = cancel;
  if (cancel != nullptr) {
    cancel->attach(cursor->m_connection);
  }

  *out = cursor;

  return (DB_SUCCESS);
}

/** Select known time-series sources, then take their S locks in order. */
db_status_t db_cursor::lock_tables(const std::vector<std::string> &names) {
  ut_a(m_table_locks.empty());

  /* Collect the full set before locking. CTE names and SQL tables do not
  need time-series locks; the set sorts and deduplicates the remaining names. */
  std::set<std::string> requests;

  for (const std::string &name : names) {
    const db_table *table = m_storage->find_table(name);
    if (table != nullptr && table->exists()) {
      requests.insert(name);
    }
  }

  /* Every query takes table locks in the same order to avoid deadlocks. */
  for (const std::string &name : requests) {
    m_table_locks.emplace_back();
    if (const db_status_t err = m_storage->lock_table(
            name, db_table_lock_mode_t::SHARED, m_table_locks.back(), m_cancel);
        !err.ok()) {
      m_table_locks.pop_back();

      return (err);
    }
  }

  return (DB_SUCCESS);
}

/** Detect newly visible sources without taking locks out of order.
A missing mode requires releasing the old snapshot and reacquiring all modes. */
bool db_cursor::tables_locked(const std::vector<std::string> &names) const {
  for (const std::string &name : names) {
    if (m_snapshot.m_tables.count(name) == 0) {
      continue;
    }

    const db_table *table = m_storage->find_table(name);
    ut_a(table != nullptr);

    if (std::none_of(m_table_locks.begin(), m_table_locks.end(),
                     [table](const db_table_lock_guard &guard) {
                       return (guard.holds(*table));
                     })) {
      return (false);
    }
  }

  return (true);
}

/** Start a SELECT, or EXPLAIN of it, over one consistent snapshot, for reading
its rows chunk by chunk. */
db_status_t db::open_cursor(const std::string &sql, bool explain,
                            db_cursor **out, query_cancel *cancel,
                            query_params_t params) {
  *out = nullptr;

  db_cursor *cursor = nullptr;
  if (const db_status_t err =
          open_cursor_low(sql, explain, &cursor, cancel, std::move(params));
      !err.ok()) {
    db_cursor::destroy(cursor);

    return (err);
  }

  *out = cursor;

  return (DB_SUCCESS);
}

/** Analyze, lock and snapshot, then open the query on one cursor. */
db_status_t db::open_cursor_low(const std::string &sql, bool explain,
                                db_cursor **cursor, query_cancel *cancel,
                                query_params_t params) {
  if (const db_status_t err = create_cursor(cursor, cancel); !err.ok()) {
    return (err);
  }

  query_statement statement(std::move(params));
  if (const db_status_t err = statement.parse((*cursor)->m_connection, sql);
      !err.ok()) {
    return (err);
  }

  /* Check the statement, and find its tables, before taking a snapshot. */
  query_ranges_t ranges;
  std::vector<std::string> tables;
  if (const db_status_t err = statement.analyze(ranges, tables); !err.ok()) {
    return (err);
  }

  for (;;) {
    if (const db_status_t err = (*cursor)->lock_tables(tables); !err.ok()) {
      return (err);
    }

    UT_DEBUG_SYNC("db.before_query_snapshot");
    if (const db_status_t err = m_storage->take_snapshot(
            (*cursor)->m_connection, tables, ranges,
            (*cursor)->m_memtable_snapshot, (*cursor)->m_snapshot, cancel);
        !err.ok()) {
      return (err);
    }

    if ((*cursor)->tables_locked(tables)) {
      break;
    }

    /* Drop the transaction, pin and old modes; lock the new sorted set. */
    db_cursor::destroy(*cursor);

    if (const db_status_t err = create_cursor(cursor, cancel); !err.ok()) {
      return (err);
    }
  }

  if (cancel != nullptr && cancel->requested()) {
    return (DB_INTERRUPTED);
  }

  if (const db_status_t err = query_cursor::open(
          (*cursor)->m_connection, (*cursor)->m_snapshot, statement, explain,
          std::move(ranges), &(*cursor)->m_query);
      !err.ok()) {
    return (err);
  }

  if (cancel != nullptr) {
    cancel->detach();

    (*cursor)->m_cancel = nullptr;

    if (cancel->requested()) {
      return (DB_INTERRUPTED);
    }
  }

  return (DB_SUCCESS);
}

/** Return the column metadata fixed when the query was opened. */
const std::vector<query_column_t> &db_cursor::columns() const {
  return (m_query->columns());
}

/** Read the next chunk through the cursor's query. */
db_status_t db_cursor::fetch(query_rows_t &rows) {
  return (m_query->fetch(rows));
}

/** Open a temporary cursor and collect DuckDB's query plan. */
db_status_t db::explain(const std::string &sql, std::string &plan,
                        query_params_t params) {
  ut_a(plan.empty());

  db_cursor *cursor = nullptr;

  db_status_t err = open_cursor(sql, true, &cursor, nullptr, std::move(params));
  if (!err.ok()) {
    return (err);
  }

  query_rows_t rows;

  for (;;) {
    err = cursor->fetch(rows);
    if (!err.ok() || rows.empty()) {
      break;
    }

    for (size_t r = 0; r < rows.size(); ++r) {
      for (size_t c = 0; c < rows[r].size(); ++c) {
        plan += rows[r][c].m_string;
        plan += '\n';
      }
    }
  }

  db_cursor::destroy(cursor);

  if (!err.ok()) {
    plan.clear();
  }

  return (err);
}
