# PulseTen User Guide

English | [简体中文](guide.zh-CN.md)

This guide explains how to use PulseTen from C and Go: the data model, writing and querying, SQL tables, retention, durability and operation. For every function and option, see the API reference: [include/pulseten.h](../include/pulseten.h) for C and `go doc -all` in [go/](../go) for Go.

- [Concepts](#concepts)
- [Opening and closing](#opening-and-closing)
- [Writing points](#writing-points)
- [Managing time-series tables](#managing-time-series-tables)
- [Querying](#querying)
- [SQL tables](#sql-tables)
- [Partitions and retention](#partitions-and-retention)
- [Durability and recovery](#durability-and-recovery)
- [Memory and threads](#memory-and-threads)
- [Concurrency](#concurrency)
- [Errors](#errors)
- [Monitoring](#monitoring)
- [Backups and upgrades](#backups-and-upgrades)
- [Removing a database](#removing-a-database)
- [Limits](#limits)

## Concepts

**Database.** A database is a directory. One process at a time may open it; a second open, in the same process or another, fails with `LOCKED`. The library runs inside your process; there is no server.

**Time-series tables.** Metrics, events and other timestamped data go into time-series tables, written through the native write API. Every row, called a *point*, has:

| Column | Kind | Type | Notes |
| --- | --- | --- | --- |
| `time` | time | `TIMESTAMP` | Microseconds since 1970-01-01 UTC; never NULL. |
| tags | tag | `VARCHAR` | Identify the series, such as `host` or `region`. |
| fields | field | `BOOLEAN`, `BIGINT`, `DOUBLE` or `VARCHAR` | The measured values; at least one per point. |

A table's columns are defined by the writes themselves: the first accepted write creates the table and its columns, and later writes may add columns. A column never changes its kind or type. Columns a point does not name are NULL.

**SQL tables.** Reference data, such as hosts, devices and users, goes into ordinary DuckDB tables created and modified with SQL. They support standard DuckDB SQL, including transactions, constraints and indexes, with a few restrictions listed under [SQL tables](#sql-tables).

**Queries.** A query is a DuckDB `SELECT` that can read time-series tables and SQL tables together, including joins between them. Each query fixes one consistent snapshot while it opens, including writes that completed before that point and are still in memory.

**How a write is stored.** A write is appended to the write-ahead log (WAL) and to an in-memory columnar buffer, the *memtable*, and is visible to queries as soon as the call returns. A background thread flushes the memtable into DuckDB in bulk, organized into time partitions, and then deletes the WAL files it no longer needs.

## Opening and closing

Open a database with default settings, creating the directory if it does not exist. The parent directory must exist.

```c
pulseten_db_t *db = NULL;
if (pulseten_open("./metrics", NULL, &db) != PULSETEN_OK) {
  fprintf(stderr, "open: %s\n", pulseten_error_message());
  return 1;
}

/* ... */

pulseten_close(db);
```

```go
db, err := pulseten.Open("./metrics", nil)
if err != nil {
	return err
}
defer db.Close()
```

To change settings, start from the defaults and override what you need:

```c
pulseten_options_t options;
pulseten_options_init(&options);
options.m_retention_hours = 24 * 30;
options.m_wal_sync = 1;
pulseten_open("./metrics", &options, &db);
```

```go
opts := pulseten.DefaultOptions()
opts.RetentionHours = 24 * 30
opts.WALSync = true
db, err := pulseten.Open("./metrics", &opts)
```

| C field | Go field | Default | Meaning |
| --- | --- | --- | --- |
| `m_create_if_missing` | `CreateIfMissing` | on | Create the database if the directory has none. |
| `m_flush_interval_ms` | `FlushInterval` | 1 s | Longest wait before pending writes are flushed; also the maintenance interval and the delay before retrying a flush after an out-of-memory error. |
| `m_write_lock_timeout_ms` | `WriteLockTimeout` | 0 (wait forever) | Bound on each table lock wait of a write, create, set or drop. |
| `m_memtable_limit_bytes` | `MemtableLimitBytes` | 128 MiB | Writes wait while this much unflushed data is in memory; 0 never waits. |
| `m_memtable_flush_percent` | `MemtableFlushPercent` | 50 | Flush when pending column bytes reach this percentage of the memtable limit (1–100). A zero byte limit disables this trigger. |
| `m_wal_file_size_bytes` | `WALFileSizeBytes` | 128 MiB | Size at which the WAL starts a new file. |
| `m_partition_duration_hours` | `PartitionDurationHours` | 24 | Hours per time partition; fixed when the database is created. |
| `m_retention_hours` | `RetentionHours` | 0 (keep all) | Default retention for tables without their own. |
| `m_max_future_skew_seconds` | `MaxFutureSkew` | 0 (off) | Reject points further than this in the future. |
| `m_wal_sync` | `WALSync` | off | Sync the WAL before a write returns. See [Durability](#durability-and-recovery). |
| `m_duckdb_memory_limit_bytes` | `DuckDBMemoryLimitBytes` | DuckDB's default | DuckDB's buffer memory budget. |
| `m_duckdb_threads` | `DuckDBThreads` | DuckDB's default | DuckDB execution threads. |

Every setting except the partition duration applies to this open only.

Closing:

- In C, destroy every query result first, and make sure no other thread is calling into the database: `pulseten_close()` frees the handle immediately.
- In Go, `Close` closes any open `Rows` and waits for calls already running. Cancel their contexts first if you do not want to wait.

Closing does not flush the memtable. Unflushed writes stay in the WAL and are replayed on the next open. Closing does not sync the WAL either: with `WALSync` off, a power loss right after closing may still lose the most recent writes.

## Writing points

A write sends a batch of points to one table. The batch is accepted or rejected as a whole; on success it is in the WAL and visible to new queries.

```c
pulseten_tag_t tags[] = {
    {"host", 4, "web-1", 5},
    {"region", 6, "us-east", 7},
};
pulseten_field_t fields[] = {
    {"usage", 5, PULSETEN_TYPE_DOUBLE, {.m_double = 12.5}},
    {"cores", 5, PULSETEN_TYPE_BIGINT, {.m_integer = 8}},
};
pulseten_point_t point = {
    .m_time_us = (int64_t)time(NULL) * 1000000, /* now, in microseconds */
    .m_tags = tags,
    .m_tag_count = 2,
    .m_fields = fields,
    .m_field_count = 2,
};

if (pulseten_write(db, "cpu", &point, 1) != PULSETEN_OK) {
  fprintf(stderr, "write: %s\n", pulseten_error_message());
}
```

```go
err := db.Write("cpu",
	pulseten.Point{
		Time: time.Now(),
		Tags: []pulseten.Tag{
			{Name: "host", Value: "web-1"},
			{Name: "region", Value: "us-east"},
		},
		Fields: []pulseten.Field{
			{Name: "usage", Value: 12.5},
			{Name: "cores", Value: 8},
		},
	},
	// more points ...
)
```

In Go, a field's type follows its Go value: `bool` is `BOOLEAN`, integers are `BIGINT`, `float32` and `float64` are `DOUBLE`, and `string` is `VARCHAR`. Unsigned values must fit a signed 64-bit integer. Times keep microsecond precision.

When all rows share the same DOUBLE fields, use `WriteFloat64` to pass timestamps in Unix microseconds and values in row-major order. To include tags, supply one tag slice per row in `Tags`.

```go
now := time.Now().UnixMicro()
err := db.WriteFloat64("cpu", pulseten.Float64Batch{
	FieldNames: []string{"usage", "idle"},
	TimeMicros: []int64{now, now + 1},
	Values:     []float64{12.5, 87.5, 17.0, 83.0},
})
```

**Batch generously.** Each call has a fixed cost, so throughput comes from large batches: hundreds to thousands of points per call. A batch holds at most 65,536 points and about 8 MiB of data, and its points may fall on at most 32 different UTC days. Points within a batch need not be in time order, and different calls may write any times.

**Schema rules.**

- Table and column names are ASCII identifiers, matched case-insensitively and stored in lower case. Names starting with `_pt_` are reserved, and so is the column name `time`. Table names also may not start with `duckdb_`, `sqlite_`, `pragma_` or `pg_`, which DuckDB uses for its own objects.
- A new tag or field name adds a column. Earlier rows read it as NULL.
- Writing a name with another kind or type than its column has fails with `SCHEMA_CONFLICT`. Writing `cores` as a `DOUBLE` after it was created as `BIGINT`, or `host` as a field after it was a tag, is a conflict.
- A table has at most 64 columns, `time` included, so one point has at most 63 tags and fields together.
- `DOUBLE` field values must be finite.

**No deduplication.** Every accepted point is a new row. Writing the same time and tags twice stores two rows; deduplicate in the query if you need to.

**Timestamps.** Times are UTC and must be in [1900-01-01, 2200-01-01). With a retention period, a batch containing a point older than the cutoff is rejected with `INVALID_ARGUMENT`. With `MaxFutureSkew` set, a batch containing a point too far in the future is rejected the same way.

**Tags are not indexed.** PulseTen creates no index on tags. A query filtering only on tags reads every partition in its time range, so filter on `time` as well.

**Rejected writes.** Every error except `OUTCOME_UNKNOWN` means nothing was written. What to do next depends on the error:

- `INVALID_ARGUMENT`, `SCHEMA_CONFLICT` and `LIMIT_EXCEEDED`: fix the batch and write it again.
- `LOCK_TIMEOUT` and `OUT_OF_MEMORY`: retry the same batch.
- `IO_ERROR` and `FENCED`: close and reopen the database first; see [Errors](#errors).
- `OUTCOME_UNKNOWN`: the batch may or may not be stored. Reopen and check before writing it again.

## Managing time-series tables

A write creates its table if needed, so declaring tables is optional. Declare a table when it needs its own partition duration or retention, or should exist before data arrives:

```c
pulseten_create_table_options_t create;
pulseten_create_table_options_init(&create);
create.m_retention_hours = 24 * 7;
pulseten_create_table(db, "events", &create);
```

```go
week := uint32(24 * 7)
err := db.CreateTable("events", pulseten.CreateTableOptions{RetentionHours: &week})
```

A declared table has no columns until its first write; querying it before then fails with `TABLE_NOT_INITIALIZED`.

Change a table's retention later with `pulseten_set_table_options()` / `SetTableOptions`. A table's partition duration cannot change.

| Retention setting | C | Go |
| --- | --- | --- |
| Use the database default from Open | `PULSETEN_USE_DEFAULT_RETENTION` | `nil` |
| Keep all data | `0` | pointer to `0` |
| Keep N hours | `N` | pointer to `N` |

Remove a table and all its data with `pulseten_drop_table()` / `DropTable`. It waits for the table's open results; see [Concurrency](#concurrency). A drop first flushes the memtable, so its latency depends on how much is buffered. The name can then be reused with new columns.

List time-series tables, their columns and settings with `pulseten_catalog_snapshot()` / `Tables`. The list includes declared tables without columns and columns added by unflushed writes; SQL tables are not listed.

## Querying

Queries are DuckDB `SELECT` statements. Time-series tables are referred to by their unqualified names, or as `main.<name>`.

In C, results are read chunk by chunk, up to 2,048 rows each:

```c
pulseten_param_t params[] = {
    pulseten_param_timestamp(start_us),
    pulseten_param_timestamp(end_us),
};
pulseten_result_t *result = NULL;
if (pulseten_query_with_params(db,
                               "SELECT host, max(usage) FROM cpu "
                               "WHERE time >= $1 AND time < $2 GROUP BY host",
                               params, 2, NULL, &result) != PULSETEN_OK) {
  fprintf(stderr, "query: %s\n", pulseten_error_message());
  return 1;
}

uint32_t n = 0;
pulseten_status_t status;
while ((status = pulseten_result_fetch(result, &n)) == PULSETEN_OK && n > 0) {
  for (uint32_t row = 0; row < n; row++) {
    printf("%s %.2f\n", pulseten_result_varchar(result, 0, row, NULL),
           pulseten_result_double(result, 1, row));
  }
}
if (status != PULSETEN_OK) {
  fprintf(stderr, "fetch: %s\n", pulseten_error_message());
}
pulseten_result_destroy(result);
```

In Go, `Rows` reads them row by row:

```go
rows, err := db.Query(`
	SELECT host, time_bucket(INTERVAL 5 MINUTE, time) AS bucket, max(usage)
	FROM cpu
	WHERE time >= $1 AND time < $2
	GROUP BY host, bucket
	ORDER BY host, bucket`,
	start, end)
if err != nil {
	return err
}
defer rows.Close()

for rows.Next() {
	fmt.Println(rows.String(0), rows.Time(1), rows.Float64(2))
}
if err := rows.Err(); err != nil {
	return err
}
```

**Filter on time.** Data is stored in time partitions, and a condition on `time` lets the query skip partitions outside the range. Compare `time` directly with a constant: a timestamp parameter, a `TIMESTAMP '2026-01-01'` or `DATE '2026-01-01'` literal, or a string such as `'2026-01-01 00:30:00'`. A condition that applies a function or arithmetic to `time`, or compares it with an expression such as `now() - INTERVAL 1 HOUR`, may read every partition; pass the computed time as a parameter instead. All times are UTC, including these literals and the values `Rows.Time` returns. Check a plan with `pulseten_explain()` / `Explain`.

**Snapshots.** A query fixes its snapshot while opening: writes that complete before that point may be included, and writes after it are not visible even while rows are read. Once open, the result stays stable. The result holds its snapshot, and table locks, until it is destroyed or closed. Keep results short-lived: some writes and table changes wait for them; see [Concurrency](#concurrency).

**Parameters.** Use `$1`, `$2`, ... or `?` for values instead of formatting them into the SQL. Parameters stand for values only, not table or column names. In Go, pass `nil` for NULL, a `time.Time` for a `TIMESTAMP`, or a bool, integer, float or string.

**Result types.** Values are read as `BOOLEAN`, `BIGINT`, `DOUBLE`, `TIMESTAMP` or `VARCHAR`. Cast other DuckDB types in the query, such as `CAST(x AS DOUBLE)` or `CAST(x AS VARCHAR)`; a column of an unsupported type fails the query with `INVALID_ARGUMENT`.

**Stopping a query.** In Go, use `QueryContext` and cancel the context, or call `Rows.Interrupt` from another goroutine. In C, cancel opening with a `pulseten_cancel_t` handle passed to `pulseten_query_with_params()`, and stop a running query with `pulseten_result_interrupt()` from another thread.

**What a query may not do.** A query is a single `SELECT`. CTEs, subqueries and joins are fine; table functions, such as `read_csv()`, are rejected. Use `pulseten_exec()` / `Exec` for other statements.

## SQL tables

Create, modify and query SQL tables with `pulseten_exec()` / `Exec`, which runs SQL directly in DuckDB and discards result rows. Read them, and join them with time-series data, through queries.

```c
pulseten_exec(db, "CREATE TABLE hosts (name VARCHAR PRIMARY KEY, team VARCHAR)");

pulseten_param_t params[] = {
    pulseten_param_varchar("infra"),
    pulseten_param_varchar("web-2"),
};
pulseten_exec_with_params(db, "UPDATE hosts SET team = $1 WHERE name = $2",
                          params, 2, NULL);
```

```go
err := db.Exec(`
	CREATE TABLE hosts (name VARCHAR PRIMARY KEY, team VARCHAR);
	INSERT INTO hosts VALUES ('web-1', 'search'), ('web-2', 'ads');`)

err = db.Exec(`UPDATE hosts SET team = $1 WHERE name = $2`, "infra", "web-2")

rows, err := db.Query(`
	SELECT h.team, avg(c.usage)
	FROM cpu c JOIN hosts h ON c.host = h.name
	WHERE c.time >= $1
	GROUP BY h.team`, time.Now().Add(-time.Hour))
```

Rules of `exec`:

- Each call uses a new DuckDB connection. A transaction must begin and end within one call: `BEGIN; ...; COMMIT;`. A transaction left open is rolled back when the call returns, and session settings and temporary objects do not carry over to the next call.
- One call may hold several statements. If one fails, earlier statements outside a transaction may already have committed.
- Parameters require a single `SELECT`, `INSERT`, `UPDATE`, `DELETE` or `MERGE` statement.
- SQL cannot create, change or drop time-series tables, or touch PulseTen's internal `_pt_` objects. Time-series tables are managed only through the API above.
- Setting `fsync_mode` is rejected; `m_wal_sync` controls it. Global DuckDB settings, such as `SET memory_limit`, take effect for the whole database.
- Importing a database, or copying a whole database into PulseTen's storage, is rejected.
- Use `pulseten_exec_with_params()` with a cancel handle, or `ExecContext`, to make a call interruptible.

SQL tables are not partitioned and retention does not apply to them. Their commits are durable when the call returns; see [Durability](#durability-and-recovery).

## Partitions and retention

Time-series data is stored in time partitions aligned to whole hours since 1970-01-01 UTC. The default partition covers 24 hours. The duration is chosen when the database or table is created and never changes. Longer partitions mean fewer, larger DuckDB objects; shorter ones let time filters skip data more finely and let retention free space sooner.

Retention keeps a sliding window of recent data:

- Writes older than the cutoff are rejected.
- Queries exclude older rows immediately, at a cutoff fixed when the query starts.
- The background thread drops whole partitions once their entire span is past the cutoff, up to one partition duration plus a background pass after the cutoff. Their space is freed for reuse by new data; the database file does not necessarily shrink.

Extending a table's retention can reveal rows that are still on disk; rows in dropped partitions are gone.

## Durability and recovery

| Event | Default (`WALSync` off) | `WALSync` on |
| --- | --- | --- |
| Process crash | No acknowledged write is lost. | No acknowledged write is lost. |
| Operating system crash or power loss | The most recent acknowledged writes may be lost. | No acknowledged write is lost. |
| Write latency | Returns after writing to the OS page cache. | Waits for a sync; concurrent writes share one sync. |

With the default, writes reach the disk when the operating system writes them back, or when the background thread flushes them, whichever comes first: every flush syncs the WAL first. The background thread flushes the visible prefix when the memtable accumulates 204,800 pending rows across all tables and partitions, pending column bytes reach the configured percentage of the memtable limit (50% by default), or the oldest pending write has waited the flush interval (1 s by default). Scheduling and I/O can delay completion. Commits to SQL tables are synced either way, but on macOS not past the drive's own cache.

On open, PulseTen replays the WAL into the memtable. Records newer than the stored sequence are replayed and their full payload is verified; records already stored have only their framing checked and their payload is not read, so a successful open does not prove those payloads are intact. In the newest WAL file, recovery stops at the first damaged or incomplete record, as after a power loss, and discards the rest of the file, even intact records after it; this damage is not reported as an error. Damage in an older WAL file, or a WAL that does not reach data already stored, fails the open with `CORRUPTION`.

A WAL file is deleted once all its writes are stored in DuckDB. When every write is stored, as in an idle database, only one WAL file holding just its header remains.

## Memory and threads

PulseTen's memory use has two main parts:

- **Memtable.** Unflushed writes, bounded by `m_memtable_limit_bytes` (default 128 MiB). When it is full, a waiting writer wakes the background thread to flush any already published writes, even below the configured flush threshold. `m_throttled_writes` / `ThrottledWrites` counts writes that waited.
- **DuckDB.** Query execution, storage buffers and flushes use DuckDB's buffer manager, bounded by `m_duckdb_memory_limit_bytes`. The default is DuckDB's own, a share of physical memory. Set it explicitly when the process must stay within a budget.

`m_duckdb_threads` sets DuckDB's execution threads for queries and flushes. PulseTen itself adds one background thread.

## Concurrency

- A database handle may be used by any number of threads or goroutines at once. Writes from different threads are group-committed to the WAL together.
- In C, `pulseten_close()` must not overlap any other call on the same handle.
- A query result is read by one thread at a time; only the interrupt call may come from another thread.
- Queries do not block ordinary writes. A write that adds a column, and a table's set or drop, wait for that table's open results, and later queries and writes on the table queue behind them. `m_write_lock_timeout_ms` / `WriteLockTimeout` bounds these waits; on timeout, the call fails with `LOCK_TIMEOUT` and nothing changes.

## Errors

Every C function returning `pulseten_status_t` sets a per-thread message, read with `pulseten_error_message()`. In Go, errors are `*pulseten.Error` values with a `Code` and a message; compare them with `errors.Is(err, pulseten.ErrSchemaConflict)` and similar.

| Status | Meaning | What to do |
| --- | --- | --- |
| `INVALID_ARGUMENT` | Bad input, unknown table, or a rejected statement. Nothing changed. | Fix the input. |
| `SCHEMA_CONFLICT` | A write gives a column another kind or type. Nothing written. | Fix the input. |
| `LIMIT_EXCEEDED` | A size or count limit was exceeded. | Split the batch or shorten values. |
| `LOCK_TIMEOUT` | A table lock wait expired. Nothing changed. | Retry. |
| `TABLE_NOT_INITIALIZED` | A declared table has no columns yet. | Write to it first. |
| `INTERRUPTED` | The query or call was cancelled. | — |
| `LOCKED` | Another handle or process has the database open. | Close it first. |
| `ERROR` | A SQL error, or a failure without a more specific code. | Read the message. |
| `OUT_OF_MEMORY` | An allocation failed. | Retry later or lower memory use. |
| `IO_ERROR` | An operating system I/O call failed. | Check the disk; reopen after a failed write. |
| `CORRUPTION` | Stored data failed validation. | Keep the directory for inspection; restore from a [backup](#backups-and-upgrades). |
| `FENCED` | An earlier failure stopped the database. | Close and reopen. |
| `OUTCOME_UNKNOWN` | The operation may or may not have taken effect. | Reopen and check before retrying. |

A database is *fenced* after a failure that leaves its state uncertain, such as a failed WAL write: it stops serving. Every later call, query or write, fails with `FENCED`; close the handle and reopen, which recovers from the WAL.

## Monitoring

`pulseten_stats()` / `Stats` returns counters, including:

| Counter | Meaning |
| --- | --- |
| `m_visible_seq`, `m_flushed_seq` | Sequence numbers of the newest visible and newest stored write. The difference is what lives only in the memtable and WAL. |
| `m_memtable_bytes` | Unflushed data in memory. |
| `m_wal_file_count` | WAL files on disk. |
| `m_background_flushes`, `m_background_errors` | Background flushes that stored data, and background passes that failed. |
| `m_throttled_writes` | Writes that waited for memtable space. |
| `m_expired_partitions` | Partitions dropped by retention. |

When `m_background_errors` grows, read the latest failure with `pulseten_copy_background_error()` / `BackgroundError`. A failed flush is retried on the next pass, and writes stay safe in the WAL meanwhile, unless the failure fenced the database; then reopen it.

## Backups and upgrades

To back up a database, close it and copy the whole directory, WAL files included. The copy opens like the original. There is no online backup yet: do not copy the directory while it is open.

Until 0.1.0, the first stable release, each 0.1.0-rc.N release candidate may change the API or the on-disk format; read the [changelog](../CHANGELOG.md) before upgrading, and keep a backup of databases you cannot recreate.

## Removing a database

`pulseten_drop_database()` / `DropDatabase` removes a closed database directory: its data, WAL and spill files. It refuses directories containing unknown files or links, so it cannot delete unrelated data by mistake. Close every handle first.

## Limits

| Limit | Value |
| --- | --- |
| Points per write | 65,536 |
| Data per write | about 8 MiB |
| UTC days per write | 32 |
| Columns per table, `time` included | 64 |
| Table or column name | 128 bytes |
| Tag or field string | 1 MiB |
| Timestamps | [1900-01-01, 2200-01-01) UTC, microsecond precision |
| Partition duration | 1 to 8,784 hours |
| Retention | up to 2,640,000 hours |
| Rows per C result chunk | 2,048 |
