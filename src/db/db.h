/*-------------------------------------------------------------------------
 *
 * Copyright (c) 2026, The PulseTen Authors
 * SPDX-License-Identifier: Apache-2.0
 *
 * db.h
 *    Coordinates database lifetime, namespaces and SQL.
 *
 * Lock order. A lock may be taken while holding only locks above it:
 *
 *   1. db::m_namespace_lock       X for SQL naming changes, S for first
 *                                  time-series writes, create and drop
 *   2. db_table::m_table_lock     table S/X, several in name order;
 *                                  storage::m_tables_mutex is released first
 *   3. storage::m_flush_mutex     storage transactions and WAL cleanup
 *   4. storage::m_snapshot_mutex  S to fix a query snapshot, X to publish
 *                                  memtable visibility or storage changes
 *   5. wal::m_io_mutex            never under storage::m_write_mutex
 *   6. wal::m_state_mutex
 *   7. storage::m_write_mutex     write queue and database failure state
 *   8. storage::m_tables_mutex    table directory and logical metadata
 *   9. db_table::m_schema_mutex
 *  10. memtable::m_mutex
 *
 * Leaf mutexes do not enclose waits for the locks above:
 * query_cancel::m_mutex, query_registry::m_mutex,
 * db_table::m_latest_schema_mutex and the internal mutexes of ut_event_t and
 * ut_rwlock.
 *
 *-------------------------------------------------------------------------
 */

#ifndef db_h
#define db_h

#include <cstddef>
#include <cstdint>
#include <deque>
#include <optional>
#include <string>
#include <vector>

#include "db_directory.h"
#include "db_table.h"
#include "ingest.h"
#include "memtable.h"
#include "query.h"
#include "storage.h"
#include "ut.h"
#include "wal.h"

/** A query being read chunk by chunk. */
class db_cursor;

/** Owns one open database and its coordinated operations. */
class db final : private ut_noncopyable {
 public:
  /** Settings of a database. */
  struct options_t {
    /** Validate options before the directory is touched. */
    db_status_t validate() const;

    /** Byte threshold for background flushes, rounded up to the next byte. */
    uint64_t flush_threshold_bytes() const;

    /** Allow creation of a database at a missing or uninitialized path. */
    bool m_create_if_missing{true};

    /** Longest wait before pending writes are flushed, also the maintenance
    and flush OOM retry interval, in milliseconds; must be greater than 0.
    Size triggers flush sooner; work and scheduling add to elapsed time. */
    uint32_t m_flush_interval_ms{1000};

    /** Maximum wait, in milliseconds, for each table or namespace lock taken
    by a write, create, set or drop; 0 waits indefinitely. Default: 0. A
    timeout rejects the write before it enters the WAL. */
    uint32_t m_write_lock_timeout_ms{0};

    /** New writers wait while unretired column data is at or above this many
    bytes; 0 disables waiting. Excludes planning buffers and retired batches
    held by snapshots. */
    uint64_t m_memtable_limit_bytes{128 * 1024 * 1024};

    /** Memtable flush threshold, from 1 to 100 percent of the byte limit. */
    uint32_t m_memtable_flush_percent{50};

    /** Size at which the WAL starts a new file. */
    uint64_t m_wal_file_size_bytes{WAL_DEFAULT_FILE_SIZE_BYTES};

    /** Default hours covered by one time partition, 1 to
    STORAGE_MAX_PARTITION_HOURS. Used when the directory is created; an existing
    one keeps its own. */
    uint32_t m_partition_duration_hours{STORAGE_DEFAULT_PARTITION_HOURS};

    /** Default retention in hours, at most STORAGE_MAX_RETENTION_HOURS; 0 keeps
    everything. Table overrides take precedence. Queries exclude expired rows;
    physical cleanup drops only whole partitions. */
    uint32_t m_retention_hours{0};

    /** Maximum future timestamp offset in seconds for new writes. Zero
    disables this check; applies to this open only, never to WAL replay. */
    uint32_t m_max_future_skew_seconds{0};

    /** Sync each WAL group before acknowledging its writes, and DuckDB commits
    past the drive's cache. When false, the most recent acknowledged writes may
    be lost on a system crash or power loss. */
    bool m_wal_sync{false};

    /** Shared DuckDB budget in bytes. 0 uses DuckDB's default. */
    uint64_t m_duckdb_memory_limit_bytes{0};

    /** DuckDB execution threads; 0 keeps its platform default for this open. */
    uint32_t m_duckdb_threads{0};
  };

  /** Mutable table settings; omitted retention inherits the open default. */
  struct table_options_t {
    std::optional<uint32_t> m_retention_hours;
  };

  /** Initial settings; zero partition hours selects the durable default. */
  struct create_table_options_t {
    uint32_t m_partition_duration_hours{0};
    std::optional<uint32_t> m_retention_hours;
  };

  /** Persist a table declaration; the first write defines its columns. */
  db_status_t create_table(const std::string &name,
                           const create_table_options_t &options);

  /** Drop a managed table durably after a global flush. */
  db_status_t drop_table(const std::string &name);

  /** Replace a table's mutable settings without flushing its data. */
  db_status_t set_table_options(const std::string &name,
                                const table_options_t &options);

  using stats_t = storage::stats_t;
  using flush_info_t = storage::flush_info_t;

  db() = default;

  ~db();

  /** Validate dir and options, then open or create the database in dir.
  REQUIRES: a new object; the caller destroys it if opening fails. */
  db_status_t open(const char *dir, const options_t &options);

  /** Stop background work and free resources. No call or cursor may remain. */
  void close();

  /** Write a batch of points to a table; thread-safe. Returns once the write is
  logged and visible to snapshots; m_wal_sync also makes it durable.
  @retval DB_SUCCESS logged and visible
  @retval DB_INVALID_ARGUMENT invalid input; nothing written
  @retval DB_SCHEMA_CONFLICT incompatible columns; nothing written
  @retval DB_LIMIT_EXCEEDED write exceeds a limit; nothing written
  @retval DB_LOCK_TIMEOUT table lock wait expired; nothing written
  @retval DB_OUT_OF_MEMORY allocation failed; nothing written
  @retval DB_ERROR write target lookup failed; nothing written
  @retval DB_IO_ERROR WAL preparation or maintenance failed; nothing written;
    reopen
  @retval DB_FENCED rejected; the database has failed, reopen
  @retval DB_CORRUPTION inconsistent catalog or write metadata
  @retval DB_OUTCOME_UNKNOWN the write may or may not be durable; do not retry
    blindly; reopen the database */
  db_status_t write(const char *table_name, size_t table_name_length,
                    const ingest_point_t *points, uint32_t n_points);

  /** Store every visible, unflushed write in DuckDB in one transaction and
  retire it from the memtable. One flush runs at a time; writes and queries
  wait only while the commit is published.
  @retval DB_SUCCESS stored, or nothing to store
  @retval DB_ERROR storage operation failed; reopen
  @retval DB_OUT_OF_MEMORY rolled back for lack of memory; safe to retry
  @retval DB_IO_ERROR WAL sync or storage I/O failed; reopen
  @retval DB_CORRUPTION stored metadata disagrees with the open state; reopen
  @retval DB_FENCED an earlier failure stopped the database
  @retval DB_OUTCOME_UNKNOWN commit or rollback failed; reopen to determine
    what was stored */
  db_status_t flush(flush_info_t &info);

  /** Copy declared and initialized table metadata, sorted by name. */
  void collect_tables(std::vector<db_table_info_t> &tables);

  /** Read failures from the latest failed background pass, labeled by task.
  Successful passes and rejections after a fatal error preserve this result.
  @return the latest failed pass, or success before any background failure */
  db_status_t background_status();

  /** Read the database counters. */
  void stats(stats_t &stats);

  /** Execute DuckDB SQL on a temporary connection and discard result rows.
  Protected names are checked before execution. Transactions and session state
  stay within this call; disconnect rolls back any unfinished transaction.
  Cancellation stops waiting or execution, but does not undo commits.
  Parameter values require a single SELECT, INSERT, UPDATE, DELETE or MERGE. */
  db_status_t exec(const std::string &sql, query_cancel *cancel = nullptr,
                   query_params_t params = {});

  /** Start a SELECT, or EXPLAIN of it, over one consistent snapshot. The
  statement is planned here and runs as rows are fetched.
  Until closed, a cursor holds a DuckDB connection, a read transaction, a
  memtable snapshot and S locks on its time-series tables; the batches it
  reads outlive their flush. Thread-safe. One thread uses a cursor at a time,
  but use and close may move between threads. Close every cursor before
  db_close().
  @param[out]  out     open cursor, or NULL on failure
  @param[in]   cancel  optional opening cancellation, alive until this call
                       returns
  @return DB_SUCCESS, DB_INVALID_ARGUMENT for a refused statement, parameter
    values or result type, DB_INTERRUPTED when opening is cancelled, or a DuckDB
  failure */
  db_status_t open_cursor(const std::string &sql, bool explain, db_cursor **out,
                          query_cancel *cancel = nullptr,
                          query_params_t params = {});

  /** Show DuckDB's plan for a SELECT, as a cursor would run it.
  @param[out]  plan  initially empty string for the plan text; empty on failure
  @return DB_SUCCESS or the error of planning or fetching the EXPLAIN */
  db_status_t explain(const std::string &sql, std::string &plan,
                      query_params_t params = {});

 private:
#ifdef PT_TESTING
  /** Test-only access is implemented outside the production library. */
  friend class db_test_access;
#endif /* PT_TESTING */

  friend class db_cursor;

  /** Reject recovered time-series names that conflict with SQL tables. */
  db_status_t validate_table_names();

  /** Acquire namespace access, checking cancellation or the write deadline.
  The caller adopts the acquired mode in a standard lock guard. */
  db_status_t lock_namespace(bool exclusive, const query_cancel *cancel);

  /** Allocate a cursor with its own DuckDB connection; NULL on failure.
  @return DB_SUCCESS, DB_OUT_OF_MEMORY or DB_ERROR */
  db_status_t create_cursor(db_cursor **out, query_cancel *cancel);

  /** Open the query on a new cursor left in *cursor, which the caller
  destroys if opening fails. */
  db_status_t open_cursor_low(const std::string &sql, bool explain,
                              db_cursor **cursor, query_cancel *cancel,
                              query_params_t params);

  /* ======================== Owned resources ========================= */

  /* Initialized before publication; released only after all users stop. */

  /** Excludes Open/Drop until storage and WAL resources have closed. */
  db_directory m_directory;

  /** Time-series storage and the native database handle. */
  storage *m_storage{nullptr};

  /* ======================== Namespace changes ======================= */

  /** Namespace-changing SQL holds X through commit or rollback; first
  time-series writes hold S through publication. Taken before table locks and
  m_write_mutex. Pure DML, queries and flush do not take it. */
  ut_rwlock m_namespace_lock;
};

/** Open a database directory: create its WAL and storage if there are none,
otherwise load the storage and replay the WAL records after F.
@param[in]   dir      database directory; created if absent, parent must exist
@param[in]   options  settings, or NULL for the defaults
@param[out]  out      open database, or NULL on failure
@return DB_SUCCESS, DB_LOCKED, DB_CORRUPTION, DB_IO_ERROR, DB_ERROR,
  DB_INVALID_ARGUMENT or DB_OUT_OF_MEMORY */
db_status_t db_open(const char *dir, const db::options_t *options, db **out);

/** Remove a closed database directory; an open database returns DB_LOCKED. */
db_status_t db_drop_database(const char *dir);

/** Close a database. No call may be in progress.
@param[in]  database  database; may be NULL */
void db_close(db *database);

/** Owns a query transaction, snapshot and table locks. */
class db_cursor final : private ut_noncopyable {
 public:
  db_cursor() = default;

  ~db_cursor();

  /** Request interruption of an active cursor from any thread while it is
  open. The running or next fetch observes the request; after it returns
  DB_INTERRUPTED, every later fetch does too. Normal end is reached when
  db_cursor::fetch() returns DB_SUCCESS with empty rows; interrupting after
  that leaves later fetches successful and empty. Do not call concurrently with
  db_cursor::destroy(). */
  void interrupt();

  /** Column metadata fixed when the cursor opens; valid until close. */
  const std::vector<query_column_t> &columns() const;

  /** Read the next rows of a cursor, at most QUERY_MAX_CHUNK_ROWS.
  @param[out]  rows  the rows; empty once every row was read
  @return as query_cursor::fetch() */
  db_status_t fetch(query_rows_t &rows);

  /** Stop a query and free its cursor.
  @param[in]  cursor  cursor; may be NULL */
  static void destroy(db_cursor *cursor);

 private:
  /** Release owned resources; safe after partial initialization. */
  void close();

  /** The database creates cursors and coordinates their snapshots. */
  friend class db;

  /** Acquire time-series S locks in name order. On failure, close() releases
  the locks already acquired. */
  db_status_t lock_tables(const std::vector<std::string> &names);

  /** Check that every managed source was locked before fixing the snapshot. */
  bool tables_locked(const std::vector<std::string> &names) const;

  /** Storage holding this cursor's pinned batches. */
  storage *m_storage{nullptr};

  /** Connection running the snapshot transaction. */
  duckdb_connection m_connection{nullptr};

  /** Cancellation state; must remain valid until open_cursor() returns. */
  query_cancel *m_cancel{nullptr};

  /** Memtable writes after F. */
  memtable::snapshot_t m_memtable_snapshot;

  /** What the query sees; the query registry points here. */
  query_snapshot_t m_snapshot;

  /** The running statement; NULL until it is opened. */
  query_cursor *m_query{nullptr};

  /** Time-series S locks released only after cursor resources are stopped. */
  std::deque<db_table_lock_guard> m_table_locks;
};

#endif /* db_h */
