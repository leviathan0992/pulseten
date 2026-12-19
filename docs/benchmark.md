# Benchmark

This benchmark compares PulseTen with Prometheus TSDB and SQLite on two TSBS
use cases:

- `cpu-only`: 100 hosts, each reporting ten CPU usage fields every 10 seconds
  for 3 days.
- `devops`: the same 100 hosts reporting nine measurements every 10 seconds
  for 1 day: CPU, disk, disk I/O, kernel, memory, network, nginx, PostgreSQL
  and Redis, 101 fields in all.

The data and the queries both come from the TSBS generators, with a fixed
seed. Each engine ingests the data in bulk, then answers 20 queries of each
supported TSBS query type.

Every engine runs on the same two physical cores of an Intel Core i7-8750H
so that each one gets the same CPU budget.

![TSBS cpu-only ingestion, disk usage and query latency at 100 hosts on two cores of an Intel Core i7-8750H](assets/benchmark-tsbs.svg)

## Summary

### cpu-only

- **Ingestion.** PulseTen writes 28% more rows per second than Prometheus TSDB
  through its Go bindings and 35% more through its C API, and 5.8 to 6.1 times
  as many as SQLite. The Go bindings are within 5% of the C API.
- **Disk usage.** PulseTen needs 48 to 49 MiB, about 1.4 times Prometheus
  TSDB's 35 MiB and about a tenth of SQLite's 528 MiB.
- **Queries across many hosts.** On queries over 32 hosts or more, PulseTen
  answers 2.1 to 14.2 times faster than Prometheus TSDB and 7 to 40 times
  faster than SQLite. `double-groupby-all` takes 20 to 21 ms, against
  288 ms for Prometheus TSDB and 708 ms for SQLite.
- **Single-host queries.** On the `single-groupby` queries of one host,
  Prometheus TSDB answers in 0.07 to 2.03 ms and SQLite in 0.15 to 2.71 ms,
  while PulseTen takes 2.3 to 6.0 ms. On `high-cpu-1` PulseTen takes 4.8 to
  5.6 ms, against 1.9 ms for SQLite.
- **Large results through Go.** `high-cpu-all` returns many rows. PulseTen
  takes 21 ms through its C API and 60 ms through its Go bindings, which read
  the result row by row.

### devops

- **Ingestion.** PulseTen writes 16% more rows per second than Prometheus TSDB
  through its C API and 9% more through its Go bindings, and 10 to 11 times
  as many as SQLite.
- **Disk usage.** PulseTen needs 249 to 266 MiB, about three quarters of
  Prometheus TSDB's 351 MiB and about a seventh of SQLite's 1,802 MiB.
- **Queries.** The queries read only the CPU measurement, and PulseTen answers
  most of them about as fast as in `cpu-only`. On queries over 32 hosts or
  more it answers about 2 to 14 times faster than Prometheus TSDB and 7 to
  40 times faster than SQLite. On single-host `single-groupby` queries it
  takes 2.3 to 6.0 ms, behind both.

## Setup

### Engines

| Engine | Version | Interface | Layout |
| --- | --- | --- | --- |
| PulseTen | `main` branch at `d3ed76f`, DuckDB v2.0.1 | C API, and Go bindings with `WriteFloat64` | One time-series table per measurement |
| Prometheus TSDB | v0.316.0 | Go library with its PromQL engine | 2-hour head blocks, compacted up to 24 hours |
| SQLite | 3.54.1, through `mattn/go-sqlite3` v1.14.53 | Go `database/sql` with prepared statements | One `WITHOUT ROWID` table per measurement keyed by `(hostname, time)`, and an index on `time` |

PulseTen runs twice, through its C API and through its Go bindings, so that it
also meets the two Go engines on their own terms. The Go bindings write through
`WriteFloat64`, which takes each batch as one list of field names, one array of
timestamps and one dense array of values. DuckDB is left out: it is where
PulseTen keeps its data, not an alternative to it.

### Durability

Every engine acknowledges a write as soon as it reaches the operating system's
page cache: a process crash loses nothing, and a power loss may lose recent
writes.

| Engine | Settings |
| --- | --- |
| PulseTen | Default options, `m_wal_sync = 0` |
| Prometheus TSDB | Default options |
| SQLite | `journal_mode = WAL` and `synchronous = NORMAL` |

The engines still sync in the background. PulseTen syncs its WAL before each
flush, so that the log always covers what storage holds, and its internal
DuckDB syncs each flush. Prometheus syncs finished WAL segments and the blocks
it writes during compaction, and SQLite syncs at checkpoints.

### CPU and memory

The machine has six physical cores and twelve logical CPUs. The benchmark
runs under `taskset -c 0,5` on two different physical cores. System services
and interrupts keep their usual CPU assignments.

Each engine gets two threads: `GOMAXPROCS=2`, two DuckDB threads for PulseTen
and `PRAGMA threads = 2` for SQLite. Each engine also gets 1 GiB for its own
use: PulseTen's memtable and DuckDB buffer manager together, SQLite's page
cache, and the Go heap limit.

### Data

Both use cases come from `tsbs_generate_data --seed=123`, starting at
2016-01-01 UTC at a 10-second interval. Every row carries ten tags,
`hostname`, `region`, `datacenter`, `rack`, `os`, `arch`, `team`, `service`,
`service_version` and `service_environment`.

| Use case | Duration | Measurements | Fields per host and interval | Rows | Values |
| --- | --- | --- | --- | --- | --- |
| `cpu-only` | 3 days | 1 | 10 | 2,592,000 | 25,920,000 |
| `devops` | 1 day | 9 | 101 | 7,776,000 | 87,264,000 |

In `devops`, some measurements carry tags of their own: `disk` has `path` and
`fstype`, `diskio` has `serial`, `net` has `interface`, and `nginx` and
`redis` have `port` and `server`. Each engine stores them as further string
tags or labels.

Every engine stores the fields as 64-bit floats, the only type Prometheus
stores. Every engine reads the same pre-generated file, mapped and faulted in
before timing.

### Ingestion

Rows arrive in time order, 10,000 at a time. In `devops` the rows of a batch
are split by measurement. A batch is one write call per measurement for
PulseTen, one Prometheus appender commit, or one SQLite transaction.
Prometheus keeps each field of each host as a series of its own, so for it a
`cpu-only` batch holds 100,000 samples. Building an engine's input from the
data is timed.

Throughput is measured from the first write until the last one returns.
Prometheus compacts its head in the background while it ingests, as it does in
service; because days of data arrive within seconds, that compaction falls
within the measured time instead of spreading over two-hour intervals.

### Queries

`tsbs_generate_queries` with the same seed generates 20 queries of each type.
Both use cases share the same 16 types, which read only the CPU measurement.

| Query type | What it computes |
| --- | --- |
| `single-groupby-1-1-1` | Max of 1 field of 1 host, 1 hour, per minute |
| `single-groupby-1-1-12` | Max of 1 field of 1 host, 12 hours, per minute |
| `single-groupby-1-8-1` | Max of 1 field of 8 hosts, 1 hour, per minute |
| `single-groupby-5-1-1` | Max of 5 fields of 1 host, 1 hour, per minute |
| `single-groupby-5-1-12` | Max of 5 fields of 1 host, 12 hours, per minute |
| `single-groupby-5-8-1` | Max of 5 fields of 8 hosts, 1 hour, per minute |
| `cpu-max-all-1` | Max of every field of 1 host, 8 hours, per hour |
| `cpu-max-all-8` | Max of every field of 8 hosts, 8 hours, per hour |
| `cpu-max-all-32-24` | Max of every field of 32 hosts, 24 hours, per hour |
| `double-groupby-1` | Mean of 1 field of every host, 12 hours, per host and hour |
| `double-groupby-5` | Mean of 5 fields of every host, 12 hours, per host and hour |
| `double-groupby-all` | Mean of every field of every host, 12 hours, per host and hour |
| `high-cpu-1` | Rows of 1 host with `usage_user` above 90, 12 hours |
| `high-cpu-all` | Rows of every host with `usage_user` above 90, 12 hours |
| `groupby-orderby-limit` | Max of 1 field across every host per minute, the last 5 minutes before a random time |
| `lastpoint` | The latest row of every host |

PulseTen and SQLite run the SQL that TSBS generates for TimescaleDB, differing
only in how they write a timestamp and a time bucket. Prometheus runs the
PromQL that TSBS generates for Prometheus-compatible databases, as range
queries. Queries that group into time buckets have their start and end rounded
down to a bucket boundary, and Prometheus evaluates each bucket 1 ms before it
ends, so that SQL buckets and PromQL windows cover the same rows.
`high-cpu-*`, `groupby-orderby-limit` and `lastpoint` have no PromQL form in
TSBS, so Prometheus answers 12 of the 16 types.

After ingestion the database is reopened and its files are read once, so that
every engine starts from a warm page cache. Every query then runs once untimed
and once timed. A query is timed until its result is drained and every numeric
value read as a float.

Every result is checked against the first PulseTen run by its value count and
the sum of its values. All 6,000 results of each use case match.

### Runs

Each engine runs 5 times, in an order that rotates every run, each run in a new
process. Before each run, dirty pages are synced to disk. The tables report the
median of the 5 runs, with the range in brackets. For queries, each run
reports the median latency of the 20 queries of a type.

### Environment

| Item | Value |
| --- | --- |
| CPU | Intel Core i7-8750H, 6 cores at 2.2 GHz, up to 4.1 GHz, `performance` governor |
| Memory | 15.2 GiB usable |
| Disk | Samsung 970 EVO Plus NVMe SSD, XFS |
| System | Rocky Linux 9.9, kernel 5.14 |
| Toolchain | GCC 15.2.1, Go 1.27.4 |
| PulseTen build | `-O3 -DNDEBUG` |

Both use cases run at scale 100 with two threads per engine and
page-cache durability. Before each run, the harness waits for the CPU
package temperature to fall to 64 °C or below.

## Results: cpu-only

### Ingestion

| Engine | Rows per second | Disk (MiB) | Peak RSS (MiB) |
| --- | --- | --- | --- |
| PulseTen (C) | 803,077 [778,648 – 855,075] | 48.0 [47.8 – 49.0] | 608 [601 – 610] |
| PulseTen (Go) | 763,311 [735,578 – 810,646] | 49.0 [48.3 – 49.8] | 736 [687 – 744] |
| Prometheus TSDB | 596,596 [585,221 – 605,262] | 35.3 [35.3 – 44.0] | 371 [369 – 377] |
| SQLite | 132,544 [125,755 – 133,065] | 528 [528 – 528] | 851 [850 – 853] |

### Query latency

Milliseconds.

| Query type | PulseTen (C) | PulseTen (Go) | Prometheus TSDB | SQLite |
| --- | --- | --- | --- | --- |
| `single-groupby-1-1-1` | 2.29 [2.24 – 2.30] | 2.28 [2.27 – 2.34] | 0.072 [0.072 – 0.078] | 0.146 [0.144 – 0.156] |
| `single-groupby-1-1-12` | 3.82 [3.80 – 3.86] | 3.99 [3.92 – 4.08] | 0.445 [0.441 – 0.451] | 1.51 [1.47 – 1.59] |
| `single-groupby-1-8-1` | 2.92 [2.88 – 2.96] | 2.93 [2.86 – 3.03] | 0.324 [0.322 – 0.330] | 0.872 [0.805 – 0.908] |
| `single-groupby-5-1-1` | 2.69 [2.67 – 2.74] | 2.72 [2.67 – 2.75] | 0.248 [0.247 – 0.262] | 0.255 [0.247 – 0.262] |
| `single-groupby-5-1-12` | 5.67 [5.64 – 5.73] | 5.95 [5.91 – 6.07] | 2.03 [2.03 – 2.04] | 2.71 [2.64 – 2.79] |
| `single-groupby-5-8-1` | 3.43 [3.38 – 3.52] | 3.44 [3.35 – 3.48] | 1.46 [1.45 – 1.47] | 1.44 [1.39 – 1.47] |
| `cpu-max-all-1` | 5.99 [5.95 – 6.07] | 5.95 [5.87 – 5.97] | 1.69 [1.64 – 1.73] | 1.98 [1.90 – 2.03] |
| `cpu-max-all-8` | 7.97 [7.90 – 7.97] | 7.77 [7.73 – 7.85] | 13.8 [13.7 – 14.1] | 16.5 [16.1 – 16.7] |
| `cpu-max-all-32-24` | 23.5 [23.5 – 23.6] | 23.4 [23.3 – 23.5] | 179 [178 – 180] | 213 [209 – 214] |
| `double-groupby-1` | 13.5 [13.5 – 13.6] | 14.0 [13.7 – 14.2] | 28.9 [28.7 – 28.9] | 540 [535 – 544] |
| `double-groupby-5` | 16.7 [16.5 – 16.9] | 17.5 [17.3 – 17.7] | 144 [143 – 145] | 625 [619 – 626] |
| `double-groupby-all` | 20.2 [20.2 – 20.6] | 21.4 [21.2 – 21.6] | 288 [287 – 290] | 708 [705 – 712] |
| `high-cpu-1` | 4.84 [4.82 – 4.88] | 5.60 [5.47 – 5.99] | — | 1.90 [1.84 – 2.01] |
| `high-cpu-all` | 21.3 [21.2 – 21.8] | 60.1 [59.4 – 61.1] | — | 443 [439 – 459] |
| `groupby-orderby-limit` | 26.2 [26.0 – 26.4] | 26.9 [26.7 – 27.1] | — | 915 [909 – 934] |
| `lastpoint` | 13.3 [13.3 – 13.4] | 13.8 [13.6 – 13.9] | — | 251 [249 – 259] |

## Results: devops

![TSBS devops ingestion, disk usage and query latency at 100 hosts on two cores of an Intel Core i7-8750H](assets/benchmark-tsbs-devops.svg)

### Ingestion

| Engine | Rows per second | Disk (MiB) | Peak RSS (MiB) |
| --- | --- | --- | --- |
| PulseTen (C) | 653,959 [647,663 – 660,507] | 249 [237 – 269] | 1,416 [1,380 – 1,492] |
| PulseTen (Go) | 611,704 [604,677 – 629,391] | 266 [244 – 279] | 1,466 [1,454 – 1,552] |
| Prometheus TSDB | 562,086 [558,519 – 568,315] | 351 [349 – 351] | 1,071 [1,056 – 1,079] |
| SQLite | 59,358 [58,599 – 60,405] | 1,802 [1,802 – 1,802] | 1,905 [1,904 – 1,906] |

### Query latency

Milliseconds.

| Query type | PulseTen (C) | PulseTen (Go) | Prometheus TSDB | SQLite |
| --- | --- | --- | --- | --- |
| `single-groupby-1-1-1` | 2.27 [2.26 – 2.30] | 2.28 [2.25 – 2.31] | 0.073 [0.072 – 0.073] | 0.157 [0.147 – 0.159] |
| `single-groupby-1-1-12` | 3.76 [3.75 – 3.78] | 3.90 [3.81 – 3.95] | 0.457 [0.455 – 0.467] | 1.61 [1.50 – 1.62] |
| `single-groupby-1-8-1` | 2.90 [2.86 – 2.95] | 2.87 [2.82 – 2.90] | 0.321 [0.320 – 0.325] | 0.878 [0.815 – 0.896] |
| `single-groupby-5-1-1` | 2.69 [2.69 – 2.71] | 2.69 [2.66 – 2.72] | 0.246 [0.245 – 0.249] | 0.257 [0.248 – 0.261] |
| `single-groupby-5-1-12` | 5.66 [5.63 – 5.85] | 6.05 [5.87 – 6.22] | 2.08 [2.07 – 2.10] | 2.77 [2.76 – 2.79] |
| `single-groupby-5-8-1` | 3.37 [3.36 – 3.45] | 3.38 [3.29 – 3.46] | 1.44 [1.43 – 1.54] | 1.47 [1.45 – 1.52] |
| `cpu-max-all-1` | 6.04 [5.95 – 6.17] | 6.00 [5.94 – 6.03] | 2.04 [2.03 – 2.08] | 2.00 [1.97 – 2.01] |
| `cpu-max-all-8` | 7.93 [7.88 – 8.15] | 7.94 [7.69 – 8.03] | 15.4 [15.3 – 15.6] | 16.9 [16.5 – 17.1] |
| `cpu-max-all-32-24` | 22.8 [22.7 – 23.1] | 22.9 [22.6 – 23.0] | 185 [185 – 186] | 218 [213 – 221] |
| `double-groupby-1` | 13.4 [13.2 – 13.6] | 13.8 [13.7 – 14.0] | 28.9 [28.9 – 29.2] | 541 [528 – 543] |
| `double-groupby-5` | 16.6 [16.5 – 16.9] | 17.5 [17.3 – 17.6] | 147 [146 – 148] | 618 [610 – 620] |
| `double-groupby-all` | 20.3 [20.1 – 20.6] | 21.5 [21.3 – 21.5] | 292 [291 – 295] | 706 [697 – 719] |
| `high-cpu-1` | 4.51 [4.41 – 5.15] | 5.26 [5.18 – 5.36] | — | 1.90 [1.85 – 2.19] |
| `high-cpu-all` | 23.1 [23.0 – 23.8] | 68.4 [67.1 – 68.6] | — | 462 [450 – 468] |
| `groupby-orderby-limit` | 10.2 [9.96 – 10.3] | 10.5 [10.2 – 10.9] | — | 304 [298 – 308] |
| `lastpoint` | 6.23 [6.19 – 6.34] | 6.46 [6.41 – 6.54] | — | 83.7 [83.0 – 102] |

## CPU usage

For each run, we divide the engine's total CPU time by elapsed time,
including ingestion, warm-up and queries. The table gives the median of
the 5 runs, in cores.

| Engine | `cpu-only` | `devops` |
| --- | --- | --- |
| PulseTen (C) | 1.60 | 1.58 |
| PulseTen (Go) | 1.59 | 1.55 |
| Prometheus TSDB | 1.05 | 1.09 |
| SQLite | 0.99 | 0.80 |

With Turbo Boost enabled, the CPU package reached 100 °C and thermal
throttling occurred during runs of every engine.
