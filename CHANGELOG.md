# Changelog

All notable changes to PulseTen. Each section is also published as the GitHub release of its version.

## 0.1.0-rc.3

### Upgrading from rc.2

- The C options structure grew by one field, `m_memtable_flush_percent`. Rebuild C and C++ callers against the rc.3 header and library together. Initialize options with `pulseten_options_init()` in C or `DefaultOptions()` in Go to pick up the default of 50 percent.

### Added

- Go applications can use `DB.WriteFloat64` with a `Float64Batch` to write timestamps, optional tags and rows that share the same DOUBLE fields. It has the same batch atomicity and durability as `DB.Write`.

### Changed

- Background flushes are due when pending writes reach 204,800 rows across all tables, use 50 percent of the memtable byte limit, or reach the flush interval. The default interval increased from 200 ms to 1 second. The byte threshold is configurable with `m_memtable_flush_percent` in C and `MemtableFlushPercent` in Go.
- PulseTen now embeds DuckDB v2.0.1, uses 16,384-row groups for new databases and sets DuckDB's automatic checkpoint threshold to 128 MiB.
- Time-range queries copy only the relevant partitions into their snapshots. Background flushes release the snapshot lock while committing to DuckDB, and WAL synchronization allows concurrent appends.
- Go batch writes reuse their allocation arena. On x86-64 CPUs with SSE4.2, PulseTen uses hardware CRC32C for checksums.

## 0.1.0-rc.2

The second release candidate of PulseTen 0.1.0.

### Breaking changes

- The on-disk format changed. A database written by 0.1.0-rc.1 cannot be used: opening it may fail with `CORRUPTION` or drop writes that were not yet flushed. Create a new database.
- `pulseten_query_with_cancel()` and `pulseten_exec_with_cancel()` are replaced by `pulseten_query_with_params()` and `pulseten_exec_with_params()`, which take bound parameters and an optional cancel handle.

### Added

- Bound parameters, `$1` or `?`, in queries, `exec` and `explain`. In C, build them with `pulseten_param_null()`, `pulseten_param_boolean()`, `pulseten_param_bigint()`, `pulseten_param_double()`, `pulseten_param_timestamp()` and `pulseten_param_varchar()`, and pass them to the `*_with_params()` functions. In Go, `Query`, `QueryContext`, `Exec`, `ExecContext` and `Explain` take the values as extra arguments.
- A time filter compared with a timestamp parameter skips partitions outside its range, as a literal does.
- `PULSETEN_TYPE_INVALID`, and `TypeInvalid` in Go, which `pulseten_result_column_type()` returns for an invalid column or a NULL result.
- A [user guide](https://github.com/leviathan0992/pulseten/blob/v0.1.0-rc.2/docs/guide.md), also in [Chinese](https://github.com/leviathan0992/pulseten/blob/v0.1.0-rc.2/docs/guide.zh-CN.md).

### Changed

- WAL files are deleted as soon as all their writes are stored, so an idle database keeps a single WAL file holding only its header.
- `pulseten_stats()` accepts a NULL output and then does nothing.

## 0.1.0-rc.1

The first release candidate of PulseTen 0.1.0, an embedded time-series database built on DuckDB.

This is a pre-release. Until 0.1.0, each release candidate may change the API or the on-disk format, and a database written by one candidate may not open with the next.

### Features

- Time-series tables written through a native C and Go API, with schemas created by the writes themselves.
- SQL tables in the same database, read and written through SQL with ACID transactions, and joined with time-series data in one query.
- Writes visible to queries as soon as they return; each query reads stored and in-memory data as one consistent snapshot.
- Hour-aligned time partitions, pruned by time filters, with retention that drops expired partitions whole.
- A group-committed write-ahead log, replayed on open. Optional WAL sync makes each write durable before it returns.
- A single header and a self-contained static library that includes DuckDB.

### Installation

```bash
go get github.com/leviathan0992/pulseten/go@v0.1.0-rc.1
```

The Go package links prebuilt libraries, so neither PulseTen nor DuckDB is compiled. It requires Go 1.22+ and a C/C++ compiler.

| Platform | Build command |
| --- | --- |
| macOS 12+ on Apple silicon | `go build` |
| Linux on x86-64 or ARM64, glibc | `go build` |
| Linux on x86-64 or ARM64, musl (such as Alpine) | `go build -tags pulseten_use_musl` |

Other platforms, and C and C++ programs, build the library from source; see the README.
