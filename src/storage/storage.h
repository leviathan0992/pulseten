/*-------------------------------------------------------------------------
 *
 * Copyright (c) 2026, The PulseTen Authors
 * SPDX-License-Identifier: Apache-2.0
 *
 * storage.h
 *    Owns the WAL, memtable and DuckDB file.
 *
 * A write becomes visible to queries after its WAL group succeeds. Flush
 * syncs the WAL, commits visible batches to DuckDB, then retires them from
 * the memtable. Recovery rebuilds the memtable from WAL records after the
 * stored boundary F.
 *
 * The storage lock keeps the DuckDB snapshot and memtable pin consistent
 * with write publication, flush, expiry and DDL.
 *
 * The file holds four internal tables and one physical table per table
 * and time partition, alongside SQL tables. Column types and constraints
 * are in the DDL of storage.cc.
 *
 *  _pt_state: one row. flushed_seq is F; partition_duration_hours is the
 *  persistent default; wal_id is the WAL identity.
 *  +--------+-------------+---------------+--------------------------+--------+
 *  | format | flushed_seq | next_table_id | partition_duration_hours | wal_id |
 *  +--------+-------------+---------------+--------------------------+--------+
 *
 *  _pt_tables: one row per time-series table.
 *  +----------+------+--------------------------+-----------------+
 *  | table_id | name | partition_duration_hours | retention_hours |
 *  +----------+------+--------------------------+-----------------+
 *       |
 *       |  _pt_columns: the latest logical column directory. kind and type
 *       |  are the numbers of column_type_t and data_type_t.
 *       |  +----------+--------+------+------+------+
 *       +->| table_id | col_id | name | kind | type |
 *       |  +----------+--------+------+------+------+
 *       |
 *       |  _pt_partitions: one row per time partition.
 *       |  +----------+------------+--------+
 *       +->| table_id | start_hour | n_cols |
 *          +----------+------------+--------+
 *               |           |           |
 *               +-----+-----+           |
 *                     v                 v
 *          _pt_t<table_id>_p<start_hour>: one physical table per partition.
 *          +----+----+-----+---------------+
 *          | c0 | c1 | ... | c<n_cols - 1> |
 *          +----+----+-----+---------------+
 *           c0 is the time; c<i> holds column col_id i. A negative start
 *           hour is named _pt_t<table_id>_n<-start_hour>.
 *
 * Each table has a fixed partition duration. Boundaries are multiples of
 * that duration in UTC hours since 1970-01-01. Auto-created tables use the
 * database's persistent default. Declared tables may have no columns or
 * partitions yet.
 *
 * Flush stores consecutive writes after F in one DuckDB
 * transaction: new tables and columns, new partitions, the rows, and the
 * new F. Only after COMMIT succeeds does it publish the new catalog in
 * memory. F records which writes are stored; recovery replays only WAL
 * records after F.
 *
 * Columns are only added. A partition created before a column existed gets
 * the column when a later write needs it; its older rows read as NULL.
 *
 * storage::expire_partitions() drops whole partitions whose hours have all
 * passed a cutoff, in one transaction.
 *
 * SQL tables and views use DuckDB's catalog and transactions. Their
 * names must not conflict with internal or time-series tables. Retention
 * applies only to time-series data.
 *
 *-------------------------------------------------------------------------
 */

#ifndef storage_h
#define storage_h

#include <pthread.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <string>
#include <utility>
#include <vector>

#include <duckdb.h>

#include "db_batch.h"
#include "db_schema.h"
#include "db_table.h"
#include "memtable.h"
#include "pt_duckdb.h"
#include "ut.h"
#include "wal.h"

struct ingest_point_t;
struct storage_physical_column_t;

/** Physical columns of each table in position order, keyed by table name. */
using storage_physical_columns_t =
    std::map<std::string, std::vector<storage_physical_column_t>>;

/** Name of the storage file in the database directory. */
#define STORAGE_FILE_NAME "_pt_.duckdb"

/** Current storage format; only this value is accepted. */
#define STORAGE_FORMAT_VERSION 1

/** Default partition duration of a new file, in hours. */
#define STORAGE_DEFAULT_PARTITION_HOURS 24

/** Largest partition duration allowed, in hours. */
#define STORAGE_MAX_PARTITION_HOURS 8784

/** Largest supported retention period, in hours: about 300 years. */
#define STORAGE_MAX_RETENTION_HOURS 2640000

/** A partition, by (table id, start hour). */
using storage_partition_key_t = std::pair<uint64_t, int64_t>;

/** Metadata for one physical DuckDB partition table. */
struct storage_partition_t {
  /** First UTC hour of the partition, hour 0 being 1970-01-01; a multiple
  of the partition duration. */
  int64_t m_start_hour{0};

  /** Name of the physical DuckDB table; see storage_partition_name(). */
  std::string m_table_name;

  /** Columns c0 .. c<m_column_count - 1> exist in the physical table. */
  uint32_t m_column_count{0};
};

/** A table as stored. */
struct storage_table_t {
  /** Table id in _pt_tables. */
  uint64_t m_table_id{0};

  /** Fixed hours covered by this table's partitions. */
  uint32_t m_partition_duration_hours{STORAGE_DEFAULT_PARTITION_HOURS};

  /** nullopt inherits the current database default; zero keeps all data. */
  std::optional<uint32_t> m_retention_hours;

  /** Current logical column directory; empty before initialization. */
  schema_t m_schema;

  /** Check whether the first write has defined the columns. */
  bool initialized() const { return (!m_schema.m_columns.empty()); }

  /** Physical partitions by start hour. */
  std::map<int64_t, storage_partition_t> m_partitions;
};

/** Committed storage metadata. */
struct storage_catalog_t {
  /** Same identity as every file of this database's WAL. */
  uint64_t m_wal_id{0};

  /** All writes through this sequence are stored. */
  batch_seq_t m_flushed_seq{0};

  /** Table id the next new table gets. */
  uint64_t m_next_table_id{1};

  /** Persistent default hours covered by auto-created table partitions. */
  uint32_t m_partition_duration_hours{STORAGE_DEFAULT_PARTITION_HOURS};

  /** Time-series tables by normalized name. */
  std::map<std::string, storage_table_t> m_time_series_tables;
};

/** Inclusive time range a query may read from a table.
Empty when m_start_time_us > m_end_time_us. */
struct query_range_t {
  /** Earliest timestamp in microseconds, inclusive. */
  int64_t m_start_time_us{INT64_MIN};

  /** Latest timestamp in microseconds, inclusive. */
  int64_t m_end_time_us{INT64_MAX};
};

/** Time ranges by normalized table name; an absent table is unbounded. */
using query_ranges_t = std::map<std::string, query_range_t>;

/** A table as one query sees it. */
struct query_table_t {
  /** Fixed hours covered by this table's stored partitions. */
  uint32_t m_partition_duration_hours{STORAGE_DEFAULT_PARTITION_HOURS};

  /** Retention cutoff fixed for this query; INT64_MIN means unlimited. */
  int64_t m_cutoff_us{INT64_MIN};

  /** Logical columns visible in the snapshot. */
  schema_t m_schema;

  /** Stored partitions overlapping the visible query range. */
  std::vector<storage_partition_t> m_partitions;

  /** Pinned memtable interval; NULL if this table has no in-memory rows. */
  const memtable::snapshot_t *m_memtable_snapshot{nullptr};
};

/** Stored and in-memory data visible to one query. */
struct query_snapshot_t {
  /** Tables by normalized name. */
  std::map<std::string, query_table_t> m_tables;
};

/** One write to store; batch and schema stay valid through the flush. */
struct storage_write_t {
  /** Batch to append. */
  const batch_t *m_batch{nullptr};

  /** Column definitions for the batch. */
  const schema_t *m_schema{nullptr};
};

/** Build a physical table name from its table id and start hour.
@param[in] start_hour start UTC hour of the partition */
std::string storage_partition_name(uint64_t table_id, int64_t start_hour);

/** Return the partition's start hour for the given UTC hour. */
int64_t storage_partition_start_hour(int64_t hour,
                                     uint32_t partition_duration_hours);

/** Reads metadata in the connection's current transaction. */
class storage_catalog_reader final : private ut_noncopyable {
 public:
  /** Use the active transaction to populate catalog. */
  storage_catalog_reader(duckdb_connection conn, storage_catalog_t &catalog)
      : m_connection(conn), m_catalog(&catalog) {}

#ifdef PT_TESTING
  /** Reset and read logical metadata and partitions in the same snapshot. */
  db_status_t read();
#endif

  /** Read and validate the single row in _pt_state. */
  db_status_t read_state();

 private:
  friend class storage;

  /** Index by table id for column and partition reads. */
  using table_index_t = std::map<uint64_t, storage_table_t *>;

  /** Read and validate logical tables, indexing the entries by id. */
  db_status_t read_table_rows(table_index_t &tables);

  /** Load logical columns into their tables in column id order. */
  db_status_t read_columns(const table_index_t &tables);

  /** Load logical table schemas after read_state(). */
  db_status_t read_tables(table_index_t &tables);

  /** Read and validate partition metadata. */
  db_status_t read_partitions(const table_index_t &tables);

  /** Connection defining the metadata snapshot; closed by the caller. */
  duckdb_connection m_connection{nullptr};

  /** Catalog populated and validated by this reader. */
  storage_catalog_t *const m_catalog;
};

/** Owns the WAL, memtable and DuckDB file of an open database. */
class storage final : private ut_noncopyable {
 public:
  /** Runtime settings selected at database open. */
  struct runtime_options_t {
    /** Unretired column data that makes new writers wait, in bytes; 0 never
    waits. */
    uint64_t m_memtable_limit_bytes{0};

    /** Pending column bytes that trigger a flush; 0 disables this trigger. */
    uint64_t m_flush_threshold_bytes{0};

    /** Size at which the WAL starts a new file, in bytes. */
    uint64_t m_wal_file_size_bytes{WAL_DEFAULT_FILE_SIZE_BYTES};

    /** Pending write age and maintenance interval, in milliseconds; greater
    than 0. */
    uint32_t m_flush_interval_ms{1000};

    /** Maximum wait for each table or namespace lock, in milliseconds; 0 waits
    indefinitely. */
    uint32_t m_write_lock_timeout_ms{0};

    /** Default retention for this open, in hours; 0 keeps everything. */
    uint32_t m_retention_hours{0};

    /** Maximum future timestamp offset for new writes, in seconds; 0 disables
    the check. */
    uint32_t m_max_future_skew_seconds{0};

    /** Sync the WAL before acknowledging a write group. */
    bool m_wal_sync{false};
  };

  /** Counters of a database. */
  struct stats_t {
    /** Newest write stored in DuckDB. */
    batch_seq_t m_flushed_seq{0};

    /** Newest write visible to queries. */
    batch_seq_t m_visible_seq{0};

    /** Column data bytes in unretired memtable writes. */
    uint64_t m_memtable_bytes{0};

    /** Background flushes that stored something. */
    uint64_t m_background_flushes{0};

    /** Background passes with a new flush, WAL cleanup or expiry failure; at
    most one per pass. Rejections after a fatal error are not new failures. */
    uint64_t m_background_errors{0};

    /** Writes that had to wait for room in the memtable. */
    uint64_t m_throttled_writes{0};

    /** Current number of WAL files. */
    uint64_t m_wal_file_count{0};

    /** Partitions dropped for being past the retention period. */
    uint64_t m_expired_partitions{0};

    /** Shared DuckDB budget selected at open, in bytes. */
    uint64_t m_duckdb_memory_limit_bytes{0};

    /** Effective DuckDB execution thread setting selected at open. */
    uint32_t m_duckdb_threads{0};
  };

  /** Result of one flush. */
  struct flush_info_t {
    /** Writes stored by this flush. */
    uint64_t m_writes{0};

    /** Rows stored by this flush. */
    uint64_t m_rows{0};
  };

  storage() = default;

  ~storage();

  /** Restore table metadata and replay WAL records after F. */
  db_status_t recover(const char *dir, const runtime_options_t &options);

  /** Start maintenance after recovery and query initialization. */
  db_status_t start_flusher();

  /** Reject new operations after the first fatal failure. */
  db_status_t status() const;

  /** The partition duration stored at creation is fixed for this open. */
  uint32_t partition_duration_hours() const {
    return (m_catalog.m_partition_duration_hours);
  }

  /** Time limit for time-series table and namespace locks. */
  uint32_t write_lock_timeout_ms() const {
    return (m_options.m_write_lock_timeout_ms);
  }

  /** Look up the stable table slot without creating it. */
  const db_table *find_table(const std::string &name) const {
    return (find_table_slot(name));
  }

  /** Copy declared and initialized time-series table names into an empty
  set. */
  void collect_table_names(std::set<std::string> &names) const;

  /** Copy declared and initialized table metadata. */
  void collect_tables(std::vector<db_table_info_t> &tables) const;

  /** Resolve the table slot, then acquire its lock without the directory lock.
   */
  db_status_t lock_table(const std::string &name, db_table_lock_mode_t mode,
                         db_table_lock_guard &lock,
                         const query_cancel *cancel = nullptr,
                         uint32_t timeout_ms = 0);

  /** Lock an existing incarnation for Set or Drop, rejecting stale waiters.
  Drop holds namespace S across this call and the storage operations. */
  db_status_t lock_existing_table(const std::string &name,
                                  db_table_lock_guard &lock);

  /** Log and publish a write to the expected table incarnation. The caller
  protects namespace admission when the table may claim a new name. */
  db_status_t write(const std::string &name, uint64_t expected_generation,
                    const ingest_point_t *points, uint32_t n_points);

  /** Store the visible, unflushed writes selected at the start of the flush. */
  db_status_t flush(flush_info_t &info);

  /** Read the last failed background pass. */
  db_status_t background_status();

  /** Read current storage counters. */
  void stats(stats_t &stats);

  /** Pair a DuckDB transaction with the same version of the PulseTen view.
  The caller owns the connection, transaction and pin on partial failure. */
  db_status_t take_snapshot(duckdb_connection conn,
                            const std::vector<std::string> &names,
                            const query_ranges_t &ranges,
                            memtable::snapshot_t &pin,
                            query_snapshot_t &snapshot,
                            const query_cancel *cancel);

  /** Release a cursor's pin after the statement and read transaction end. */
  void release_snapshot(memtable::snapshot_t &pin);

  /** Persist a new declaration with no columns or physical partitions.
  Publish the declaration under the snapshot write lock after commit.
  The caller holds table X. */
  db_status_t create_table(const std::string &name, uint32_t partition_hours,
                           std::optional<uint32_t> retention_hours,
                           db_table &table);

  /** Delete a table's physical partitions and metadata in one transaction.
  The caller holds table X and has flushed its accepted writes. */
  db_status_t drop_table(const std::string &name, db_table &table);

  /** Persist mutable settings, declaring an unflushed table if necessary.
  The caller holds table X. */
  db_status_t set_table_options(const std::string &name,
                                std::optional<uint32_t> retention_hours,
                                db_table &table);

  /** Open the storage file of a directory, creating it if there is none, and
  validate its catalog.
  @param[in]   partition_duration_hours  partition duration of a new file, 1 to
                                         STORAGE_MAX_PARTITION_HOURS; an
  existing file keeps its own
  @param[out]  out                       owned storage, or NULL on failure
  @param[in]   memory_limit_bytes        shared budget in bytes; 0 uses DuckDB's
                                         default
  @param[in]   threads                   execution threads; 0 keeps DuckDB's
                                         platform default, otherwise at most
                                         PT_DUCKDB_MAX_THREADS
  @param[in]   full_sync                 sync commits past the drive's cache,
                                         which DuckDB's default does not do on
                                         macOS
  @return DB_SUCCESS, DB_INVALID_ARGUMENT for an invalid budget or thread count,
  DB_CORRUPTION, DB_IO_ERROR, DB_ERROR or DB_OUT_OF_MEMORY */
  static db_status_t open(const char *dir, uint32_t partition_duration_hours,
                          storage **out, uint64_t memory_limit_bytes = 0,
                          uint32_t threads = 0, bool full_sync = false);

  /** Check the current main schema for a table or view with this name.
  Opens a separate connection; safe alongside storage work. */
  db_status_t sql_table_exists(const std::string &name, bool &exists);

  /** Read SQL table and view names from main into an empty set during open.
  Uses the storage connection before background work and callers can run. */
  db_status_t read_sql_tables(std::set<std::string> &names);

  /** Return the native database handle for opening query connections. */
  duckdb_database database();

  /** Return the resolved DuckDB memory budget in bytes. */
  uint64_t memory_limit_bytes() const;

  /** Return the effective execution thread setting selected at open. */
  uint32_t threads() const;

  /** Return the storage connection for database initialization.
  Use only before user queries or background work can run. The connection is
  also used by appends; callers must not disconnect it or use it concurrently.
  @return the storage connection, valid until storage::destroy() */
  duckdb_connection connection();

  /** Inspect committed metadata on standalone storage or before recovery.
  The caller must exclude concurrent mutations and close. */
  const storage_catalog_t &catalog() const { return (m_catalog); }

  /** Close the storage file.
  @param[in]  st  storage; may be NULL */
  static void destroy(storage *st);

  /** Open an allocated storage object; on failure the caller deletes it.
  @param[in] initialize_catalog allow creating the catalog in an empty file */
  db_status_t initialize(const char *dir, uint32_t partition_duration_hours,
                         uint64_t memory_limit_bytes, uint32_t threads,
                         bool full_sync, bool initialize_catalog);

 private:
  /** Acquire a name slot for a table lock. Stable slots found on the fast path
  need no claim; the slow path binds a claim to the guard when creating or
  reusing a slot. Release the cache lock before taking its S/X lock.
  @param[out] out table object, or NULL on failure
  @param[in,out] guard empty guard that keeps an unpublished slot alive
  @return DB_SUCCESS or DB_OUT_OF_MEMORY */
  db_status_t acquire_table_slot(const std::string &name, db_table *&out,
                                 db_table_lock_guard &guard);

  /** Install a slot retained until close, for recovery or test setup only.
  The caller must exclude concurrent acquisition and release of this name.
  An existing slot must have no active claims; installation neither adopts
  a claimed provisional slot nor resets its count. Installed slots keep a
  zero count, so later acquisitions reuse them without reclamation claims.
  @param[out] out installed table object, or NULL on failure
  @return DB_SUCCESS or DB_OUT_OF_MEMORY */
  db_status_t install_table_slot(const std::string &name, db_table *&out);

  /** Find a published or permanent slot without creating one. Slots still
  being claimed by first writes are not returned.
  @return a pointer valid until close, or NULL */
  db_table *find_table_slot(const std::string &name) const;

  /** Restore a WAL batch and expose its schema to the next record. */
  db_status_t restore_write(db_table &table, memtable *mt, batch_seq_t seq,
                            ingest_plan_t &plan,
                            uint32_t default_partition_hours,
                            uint64_t &data_bytes);

  /** Restore a persistent name with no column directory before WAL replay.
  @param[out] out  permanent slot reserved for the name
  @return DB_SUCCESS, DB_CORRUPTION for an existing schema, or an allocation
    error */
  db_status_t restore_declared(const std::string &name, db_table *&out);

  /** Restore a stored table schema before WAL replay.
  @param[out] out  permanent slot holding the schema
  @return DB_SUCCESS, DB_CORRUPTION for duplicates, or DB_OUT_OF_MEMORY */
  db_status_t restore_schema(const schema_t &schema, db_table *&out);

  /** Guards release their slot claims. */
  friend class db_table_lock_guard;

  /** Drop one guard's claim and erase the slot if it was the last claim on a
  never-published name. */
  void release_table_slot(const std::string &name);

  /** Publish a new schema and its partition duration under directory X. */
  void publish_write_schema(db_table &table, uint32_t default_partition_hours);

  /** Stage consecutive writes and their catalog in an open DuckDB transaction.
  The caller holds m_flush_mutex and must commit on success. On error, return
  the preparation error or DB_OUTCOME_UNKNOWN if rollback failed. */
  db_status_t prepare_append(batch_seq_t base_seq,
                             const storage_write_t *writes, size_t n,
                             storage_catalog_t &next);

  /** Publish the catalog after the staged writes have committed.
  The caller holds m_flush_mutex and m_snapshot_mutex exclusively. */
  void publish_append(storage_catalog_t &next);

  /** Collect partitions ending at or before each table's retention cutoff.
  The caller holds m_flush_mutex through expire_partitions(). */
  void collect_expired_partitions(
      int64_t now_us, uint32_t default_retention_hours,
      std::vector<storage_partition_key_t> &expired_partitions) const;

  /** Drop the collected partitions in one transaction.
  The caller holds m_flush_mutex. Nonempty expiry takes m_snapshot_mutex
  exclusively through commit and publication of the catalog changes.
  Earlier query transactions retain their MVCC view.
  @return DB_SUCCESS, DB_FENCED, a transaction error, or DB_OUTCOME_UNKNOWN */
  db_status_t expire_partitions(
      const std::vector<storage_partition_key_t> &expired_partitions);

  /** State retained while one write plans, queues and commits. */
  class write_context;

  /** Row count and column data bytes of published batches. */
  struct write_counts_t {
    uint64_t m_rows{0};
    uint64_t m_bytes{0};
  };

  /** Scheduling estimates. Each field is independent of the flush sequence. */
  struct pending_flush_t {
    std::atomic<uint64_t> m_rows{0};
    std::atomic<uint64_t> m_bytes{0};
    /** min means due now, max means no deadline. */
    std::atomic<std::chrono::steady_clock::time_point> m_deadline{
        std::chrono::steady_clock::time_point::max()};
  };

  /** Add newly published counts, or restore counts and deadline after OOM. */
  void update_flush_triggers(write_counts_t added,
                             std::chrono::steady_clock::time_point deadline =
                                 std::chrono::steady_clock::time_point::max());

  /** Replay one recovered WAL payload into the memtable. */
  static db_status_t replay(void *context, batch_seq_t seq,
                            const unsigned char *payload, size_t len);

  /** Create the memtable at F; replay and directory restoration build on it. */
  db_status_t init_memtable();

  /** Rebuild the runtime table directory from the stored catalog.
  REQUIRES: the memtable exists at F.
  Must run before open_wal(): replay resolves stored column ids and schema
  versions against these entries. */
  db_status_t restore_table_directory();

  /** Open or create the WAL, replay writes after F and verify its boundaries.
  The table directory must already contain the stored schemas. */
  db_status_t open_wal(const char *dir);

  /** Record the first fatal failure and stop new writes and publication.
  REQUIRES: m_write_mutex.
  @param[in]  status  failure; later calls preserve the first cause */
  void set_status_low(const db_status_t &status);

  /** Take m_write_mutex, then record the failure as set_status_low() does.
  @param[in]  status  failure; later calls preserve the first cause */
  void set_status(const db_status_t &status);

  /** Reject writes to SQL tables in the current DuckDB catalog.
  @return DB_SUCCESS, DB_INVALID_ARGUMENT, or a connection/catalog error */
  db_status_t validate_write_table(const std::string &name);

  /** Wait for memtable capacity, waking the background flusher as needed.
  @return DB_SUCCESS if admission is allowed, or DB_FENCED */
  db_status_t wait_for_memtable_space();

  /** Check the cached time bounds against the target's current retention and
  the future skew, locating a point only on rejection.
  REQUIRES: w holds its table lock, so the retention cannot change. */
  db_status_t validate_write_times(const write_context &w) const;

  /** Reserve memory and enqueue one write under the database write lock.
  Every accepted write must reach commit_write() to release its queue node.
  @return DB_SUCCESS, DB_FENCED, or a validation or allocation error */
  db_status_t reserve_write(write_context &w);

  /** Select a queue prefix within the group limit, always including its head.
  The output vector must be empty.
  The write mutex must be held; queued writes keep the payloads alive.
  @return the sequence of the first record in the group */
  batch_seq_t build_write_group(std::vector<wal_record_t> &records,
                                write_counts_t &counts);

  /** Complete the selected writes after WAL I/O finishes. */
  void complete_writes(size_t count, const db_status_t &status);

  /** Publish the group's schemas and visible sequence under snapshot X and the
  write mutex. */
  void publish_write_group(size_t count, batch_seq_t last_seq,
                           write_counts_t counts);

  /** Publish or fail only the active WAL group after its I/O has returned;
  the caller wakes the next head. */
  void finish_write_group(size_t count, batch_seq_t last_seq,
                          db_status_t result, write_counts_t counts);

  /** Wait for the group commit of a reserved write, then make it visible.
  @retval DB_SUCCESS logged and visible
  @retval DB_OUTCOME_UNKNOWN the write may or may not be durable; reopen
  @return otherwise the error of a write that was certainly not written */
  db_status_t commit_write(write_context &w);

  /** Remove stored WAL files; failures can be retried independently. */
  db_status_t purge_wal();

  /** Store the visible, unflushed prefix. The caller holds m_flush_mutex.
  @return DB_SUCCESS, a rolled-back preparation error, DB_CORRUPTION, DB_FENCED,
    or DB_OUTCOME_UNKNOWN after commit or rollback cannot be confirmed */
  db_status_t flush_low(flush_info_t &info);

  /** Wait for a wakeup or the interval; backoff ignores early writer wakeups.
  @return false if the flusher must stop */
  bool flusher_wait(bool backoff);

  /** Flush writes, clean up the WAL, expire partitions and record failures.
  The caller must not hold m_flush_mutex or m_snapshot_mutex.
  @return the flush result, used to delay retries after OOM */
  db_status_t flusher_run();

  /** Background flusher: flush every interval, or when woken.
  @return NULL */
  static void *flusher_main(void *arg);

  /** Request shutdown and join the flusher, if it started. */
  void stop_flusher();

  /** Drop whole partitions past their table's retention cutoff. */
  db_status_t expire(int64_t now_us);

  /** Invalidate optimistic snapshots after a boundary change or before COMMIT.
   */
  void advance_snapshot_version() {
    ut_ad(m_snapshot_mutex.is_owned());

    ++m_snapshot_version;

    return;
  }

  /** Read committed metadata and schema versions from a pinned snapshot.
  @return true if any query table retains a reference to the pin */
  bool build_query_tables(const std::vector<std::string> &names,
                          const query_ranges_t &ranges,
                          const memtable::snapshot_t &pin,
                          query_snapshot_t &snapshot);

  /** Delete the table with m_flush_mutex and m_snapshot_mutex held. */
  db_status_t drop_table_low(const std::string &name);

  /** Commit declaration/settings metadata and publish only after success. */
  db_status_t write_table_options(const std::string &name,
                                  uint32_t partition_hours,
                                  std::optional<uint32_t> retention_hours);

  /** Release owned resources; safe after partial initialization. A fully
  opened database first deletes the WAL files it has stored. */
  void close();

#ifdef PT_TESTING
  /** Test-only access for repeated close and partial initialization cleanup. */
  friend class storage_test_access;
  friend class db_test_access;
#endif /* PT_TESTING */

  /** Transaction and partition plan for one append. */
  class append_context;

  /** Assert batch/schema consistency before appending. */
  void validate_append(const storage_write_t *writes, size_t n) const;

  /** Append writes inside the transaction, with pending catalog changes.
  @param[in]  writes  consecutive writes starting immediately after the
                      stored sequence number
  @return DB_SUCCESS, DB_CORRUPTION for a changed stored boundary, or a
    catalog/appender error; the caller handles rollback */
  db_status_t append_low(const storage_write_t *writes, size_t n,
                         storage_catalog_t &next);

  /** Initialize native handles and catalog; the owner cleans up on failure.
  @param[in]  partition_duration_hours  UTC hours covered by one partition
  @return DB_SUCCESS or the database-open, initialization or catalog-validation
    error */
  db_status_t open_low(const char *dir, uint32_t partition_duration_hours,
                       duckdb_config &config, bool full_sync,
                       bool initialize_catalog);

  /** Configure and open native handles; the owner cleans up every failure. */
  db_status_t open_database(const char *path, duckdb_config &config,
                            bool full_sync);

  /** Load the catalog from the internal tables and validate physical objects.
  @return DB_SUCCESS, DB_CORRUPTION or DB_ERROR */
  db_status_t load_catalog(const storage_physical_columns_t &phys_cols);

  /** Create internal tables and initial state in one transaction. */
  db_status_t create_catalog(uint32_t partition_duration_hours);

  /** Validate SQL table names and reject missing or unknown internal
  objects.
  @return DB_SUCCESS, a query error, or DB_CORRUPTION */
  db_status_t validate_catalog_tables();

  /* ===================== Owned native resources ===================== */

  /* Opened before publication; closed after all users finish. */

  /** Native database; closed after disconnecting the storage connection. */
  duckdb_database m_duckdb{nullptr};

  /** Requested memory budget during open, then the effective native setting. */
  uint64_t m_memory_limit_bytes{0};

  /** Requested thread count during open, then the resolved native setting. */
  uint32_t m_threads{0};

  /* ==================== Writable storage state ====================== */

  /** Serializes transactions on m_session and WAL cleanup. Keeps the selected
  batches and their schema versions alive while flush prepares its commit. */
  ut_mutex_t m_flush_mutex;

  /** Keeps the committed DuckDB catalog and memtable boundaries aligned while
  a query fixes its snapshot. Take exclusive mode to publish changes. */
  ut_shared_mutex_t m_snapshot_mutex;

  /** Protected by m_snapshot_mutex. New snapshots wait for publication. */
  bool m_flush_committing{false};

  /** Generation used to invalidate optimistic snapshots. */
  uint64_t m_snapshot_version{0};

  /** Storage transaction state, protected by m_flush_mutex. */
  pt_duckdb_session m_session;

  /** Committed catalog. Writers hold both locks, readers hold either lock. */
  storage_catalog_t m_catalog;

  /* ========================= Runtime state ========================== */

  /** Fixed after recovery. */
  runtime_options_t m_options;

  /** The write-ahead log. */
  wal *m_wal{nullptr};

  /** Unflushed writes and batches retained by query snapshots. */
  memtable *m_memtable{nullptr};

  /** Background flusher thread. */
  pthread_t m_flusher_thread{};

  /** The thread was started and still needs joining, even if it has exited. */
  bool m_flusher_started{false};

  pending_flush_t m_pending_flush;

  /* ================ Write queue and database status ================= */

  /** Serializes write reservations, group publication and the first failure.
  Taken after table S/X and the snapshot lock when both are needed. Released
  during WAL I/O. */
  ut_mutex_t m_write_mutex;

  /** The first fatal error is immutable after m_fenced publishes it. */
  db_status_t m_status;
  std::atomic<bool> m_fenced{false};

  /** Next database-assigned write sequence, restored from recovery. */
  batch_seq_t m_next_seq{1};

  /** Caller-owned writes in order; the front writer becomes group leader. */
  std::deque<write_context *> m_writes;

  /** WAL I/O is using the selected queue prefix. */
  bool m_write_active{false};

  /* ============ Internally synchronized table directory ============= */

  /** Protects the directory and logical table metadata. Release before taking
  a table lock, reserving a batch or performing I/O. */
  mutable ut_shared_mutex_t m_tables_mutex;

  /** Stable slots keyed by normalized name. The last guard reclaims a
  never-published temporary slot. Published slots survive DROP until close. */
  std::map<std::string, std::unique_ptr<db_table>> m_tables;

  /* ======================== Background state ======================== */

  /** close() asks the flusher to exit. */
  std::atomic<bool> m_flusher_stop_requested{false};

  /** Writes that encountered memtable backpressure, counted once per write. */
  std::atomic<uint64_t> m_throttled_writes{0};

  /* Protected by m_snapshot_mutex. */

  /** Historical diagnostic only; success does not erase the last failure. */
  db_status_t m_last_background_error;

  /** Counters; m_wal_file_count is read from the WAL when asked for. */
  stats_t m_stats;

  /* ============= Internally synchronized notifications ============== */

  /** Wakes the flusher early; the event retains requests during a pass. */
  ut_event_t m_flusher_event;

  /** Wakes space waiters to recheck memtable capacity or database failure. */
  ut_event_t m_memtable_space_event;
};

#endif /* storage_h */
