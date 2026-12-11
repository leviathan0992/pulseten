# Benchmark

This benchmark compares PulseTen with Prometheus TSDB and SQLite on two TSBS
use cases:

- `cpu-only`: 100 hosts, each reporting ten CPU usage fields every 10 seconds
  for 3 days.
- `devops`: the same 100 hosts reporting nine measurements every 10 seconds
  for 1 day: CPU, disk, disk I/O, kernel, memory, network, nginx, PostgreSQL
  and Redis, 101 fields in all.

The data and the queries both come from the TSBS generators, with a fixed
seed. Each engine ingests the data in bulk, then answers 20 queries of each of
the 16 TSBS query types.

Every engine runs on the same two cores of an Intel Celeron J1900, with the
rest of the system moved to the other two, so that each one gets the same CPU
budget.

![TSBS cpu-only ingestion, disk usage and query latency at 100 hosts on two cores of an Intel Celeron J1900](assets/benchmark-tsbs.svg)

## Summary

### cpu-only

- **Ingestion.** PulseTen writes 29% more rows per second than Prometheus TSDB
  through its Go bindings and 31% more through its C API, and 7.5 to 7.6 times
  as many as SQLite. The Go bindings are within 2% of the C API.
- **Disk usage.** PulseTen needs 49 MiB, about 1.3 times Prometheus TSDB's
  38 MiB and about a tenth of SQLite's 528 MiB.
- **Queries across many hosts.** On queries over 32 hosts or more, PulseTen
  answers 2.0 to 11.2 times faster than Prometheus TSDB and 6 to 42 times
  faster than SQLite. `double-groupby-all` takes 99 to 103 ms, against
  1,107 ms for Prometheus TSDB and 2,846 ms for SQLite.
- **Single-host queries.** On the `single-groupby` queries of one host,
  Prometheus TSDB answers in 0.33 to 7.7 ms and SQLite in 0.84 to 13 ms, while
  PulseTen takes 12 to 33 ms. On `high-cpu-1` PulseTen takes 26 to 29 ms,
  against 9.7 ms for SQLite.
- **Large results through Go.** `high-cpu-all` returns many rows; PulseTen
  takes 110 ms through its C API and 267 ms through its Go bindings, which read
  the result row by row.

### devops

- **Ingestion.** PulseTen writes 4% more rows per second than Prometheus TSDB
  through its C API and 1% fewer through its Go bindings, and 17 to 18 times
  as many as SQLite.
- **Disk usage.** PulseTen needs 257 to 273 MiB, about three quarters of
  Prometheus TSDB's 351 MiB and about a seventh of SQLite's 1,802 MiB.
- **Queries.** The queries read only the CPU measurement, and PulseTen answers
  them about as fast as in `cpu-only`. On queries over 32 hosts or more it
  answers about 2 to 11 times faster than Prometheus TSDB and 6 to 42 times
  faster than SQLite; on single-host queries it takes 12 to 32 ms, behind
  both.

## Setup

### Engines

| Engine | Version | Interface | Layout |
| --- | --- | --- | --- |
| PulseTen | `main` branch at `1536b6c`, DuckDB v2.0.1 | C API, and Go bindings with `WriteFloat64` | Default options, one time-series table per measurement |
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

The machine has four cores in two pairs, each pair sharing an L2 cache. The
benchmark runs under `taskset -c 2,3`. Everything else is moved to cores 0 and
1: systemd limits `system.slice`, `init.scope` and `user@1000.service` to them,
`irqbalance` is stopped, and every interrupt that can move is routed to them.
While the benchmark runs, other processes, the harness included, use about
0.04 of a core on cores 2 and 3.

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
| CPU | Intel Celeron J1900, 4 cores at 1.99 GHz, up to 2.42 GHz, `performance` governor; SSE4.2, no AVX |
| Memory | 3.5 GB |
| Disk | mSATA SSD, XFS |
| System | Rocky Linux 9.9, kernel 5.14 |
| Toolchain | GCC 14.2.1, Go 1.27.4 |
| PulseTen build | Release, DuckDB built for x86-64-v2 |

The harness is `bench/tsbs/run.py`, run with `--use-case cpu-only` or
`--use-case devops` and `--scales 100 --threads 2 --runs 5 --modes
page-cache`. The machine has too little memory for the 1,000-host scale.

## Results: cpu-only

### Ingestion

| Engine | Rows per second | Disk (MiB) | Peak RSS (MiB) |
| --- | --- | --- | --- |
| PulseTen (C) | 181,914 [133,328 – 184,016] | 49.0 [48.3 – 50.5] | 544 [529 – 585] |
| PulseTen (Go) | 179,373 [149,557 – 181,669] | 48.8 [47.5 – 49.8] | 635 [620 – 665] |
| Prometheus TSDB | 138,602 [137,482 – 144,967] | 37.8 [37.8 – 201] | 373 [368 – 387] |
| SQLite | 23,805 [21,894 – 23,871] | 528 [528 – 528] | 849 [849 – 943] |

### Query latency

Milliseconds.

| Query type | PulseTen (C) | PulseTen (Go) | Prometheus TSDB | SQLite |
| --- | --- | --- | --- | --- |
| `single-groupby-1-1-1` | 11.7 [11.5 – 11.7] | 11.8 [11.6 – 12.0] | 0.33 [0.33 – 0.34] | 0.84 [0.83 – 0.84] |
| `single-groupby-1-1-12` | 19.6 [19.3 – 19.7] | 19.9 [19.7 – 20.0] | 1.73 [1.51 – 1.74] | 8.96 [8.95 – 9.05] |
| `single-groupby-1-8-1` | 14.4 [14.2 – 14.9] | 14.5 [14.3 – 15.1] | 1.30 [1.29 – 1.35] | 3.71 [3.70 – 3.73] |
| `single-groupby-5-1-1` | 14.1 [13.9 – 14.1] | 14.2 [14.0 – 14.5] | 1.04 [1.02 – 1.09] | 1.23 [1.21 – 1.25] |
| `single-groupby-5-1-12` | 31.0 [31.0 – 31.6] | 32.7 [32.6 – 33.1] | 7.74 [6.65 – 7.79] | 13.4 [13.4 – 13.4] |
| `single-groupby-5-8-1` | 17.1 [16.9 – 17.6] | 17.3 [17.1 – 18.1] | 5.73 [5.71 – 5.98] | 5.71 [5.69 – 5.73] |
| `cpu-max-all-1` | 35.1 [34.5 – 35.3] | 35.0 [34.8 – 35.3] | 6.30 [6.27 – 6.66] | 7.22 [7.18 – 7.27] |
| `cpu-max-all-8` | 45.0 [44.5 – 45.4] | 44.8 [44.0 – 45.8] | 53.8 [46.8 – 54.6] | 58.7 [58.7 – 59.4] |
| `cpu-max-all-32-24` | 129 [128 – 130] | 129 [129 – 129] | 662 [661 – 663] | 762 [761 – 768] |
| `double-groupby-1` | 52.8 [52.5 – 53.0] | 53.9 [53.5 – 54.5] | 110 [91.7 – 111] | 2,203 [2,193 – 2,211] |
| `double-groupby-5` | 73.2 [73.1 – 73.3] | 75.8 [75.7 – 75.9] | 552 [458 – 552] | 2,560 [2,553 – 2,565] |
| `double-groupby-all` | 99.1 [98.2 – 99.3] | 103 [103 – 104] | 1,107 [916 – 1,111] | 2,846 [2,833 – 2,890] |
| `high-cpu-1` | 25.5 [25.3 – 26.0] | 28.7 [28.2 – 29.6] | — | 9.72 [9.67 – 9.84] |
| `high-cpu-all` | 110 [109 – 111] | 267 [267 – 268] | — | 1,784 [1,780 – 1,837] |
| `groupby-orderby-limit` | 93.3 [92.9 – 93.4] | 93.5 [93.1 – 94.0] | — | 3,393 [3,386 – 3,439] |
| `lastpoint` | 64.0 [62.8 – 64.3] | 65.2 [64.5 – 65.6] | — | 938 [938 – 939] |

## Results: devops

![TSBS devops ingestion, disk usage and query latency at 100 hosts on two cores of an Intel Celeron J1900](assets/benchmark-tsbs-devops.svg)

### Ingestion

| Engine | Rows per second | Disk (MiB) | Peak RSS (MiB) |
| --- | --- | --- | --- |
| PulseTen (C) | 155,327 [151,431 – 155,610] | 257 [251 – 259] | 1,452 [1,375 – 1,465] |
| PulseTen (Go) | 147,943 [146,487 – 149,491] | 273 [258 – 279] | 1,518 [1,466 – 1,582] |
| Prometheus TSDB | 149,601 [148,792 – 152,524] | 351 [166 – 351] | 1,087 [1,062 – 1,120] |
| SQLite | 8,729 [8,577 – 9,232] | 1,802 [1,802 – 1,802] | 1,899 [1,899 – 1,901] |

### Query latency

Milliseconds. SQLite's database is larger than the memory left for the page
cache: 65% to 89% of its pages were missing from the page cache while it
answered queries, so its latencies include disk reads.

| Query type | PulseTen (C) | PulseTen (Go) | Prometheus TSDB | SQLite |
| --- | --- | --- | --- | --- |
| `single-groupby-1-1-1` | 11.6 [11.5 – 11.8] | 11.9 [11.7 – 12.1] | 0.33 [0.33 – 0.34] | 0.86 [0.85 – 0.86] |
| `single-groupby-1-1-12` | 19.3 [19.3 – 19.6] | 19.6 [19.4 – 20.0] | 1.79 [1.74 – 1.81] | 9.15 [9.10 – 9.21] |
| `single-groupby-1-8-1` | 14.4 [14.3 – 14.7] | 14.2 [14.1 – 14.7] | 1.28 [1.28 – 1.32] | 3.84 [3.81 – 3.86] |
| `single-groupby-5-1-1` | 14.1 [13.9 – 14.1] | 13.9 [13.9 – 14.0] | 1.02 [1.00 – 1.06] | 1.24 [1.24 – 1.25] |
| `single-groupby-5-1-12` | 31.0 [30.6 – 31.4] | 32.2 [32.1 – 33.1] | 7.92 [7.88 – 8.01] | 13.6 [13.6 – 13.7] |
| `single-groupby-5-8-1` | 17.1 [16.7 – 17.8] | 17.5 [17.0 – 18.5] | 5.63 [5.59 – 5.67] | 5.81 [5.81 – 5.83] |
| `cpu-max-all-1` | 34.7 [34.5 – 34.9] | 35.0 [34.6 – 35.6] | 7.70 [6.96 – 7.74] | 7.36 [7.29 – 7.40] |
| `cpu-max-all-8` | 45.2 [44.7 – 45.4] | 45.0 [44.9 – 45.2] | 57.5 [57.5 – 57.7] | 59.8 [59.5 – 60.3] |
| `cpu-max-all-32-24` | 124 [123 – 124] | 124 [123 – 124] | 677 [659 – 679] | 826 [820 – 826] |
| `double-groupby-1` | 52.6 [52.4 – 52.6] | 53.6 [53.1 – 54.3] | 110 [110 – 111] | 2,194 [2,175 – 2,237] |
| `double-groupby-5` | 72.7 [72.0 – 73.1] | 74.7 [74.0 – 75.8] | 555 [553 – 557] | 2,598 [2,545 – 2,611] |
| `double-groupby-all` | 98.8 [97.6 – 99.0] | 102 [101 – 104] | 1,110 [1,106 – 1,114] | 2,954 [2,829 – 2,976] |
| `high-cpu-1` | 23.8 [23.8 – 24.4] | 27.0 [26.3 – 27.5] | — | 9.85 [9.82 – 10.7] |
| `high-cpu-all` | 118 [117 – 118] | 297 [296 – 298] | — | 1,930 [1,927 – 1,957] |
| `groupby-orderby-limit` | 38.0 [37.7 – 38.3] | 37.9 [37.5 – 38.5] | — | 1,137 [1,121 – 1,139] |
| `lastpoint` | 29.3 [28.9 – 29.6] | 30.2 [29.9 – 31.8] | — | 317 [317 – 318] |

## CPU usage

A sampler on core 0 reads the CPU time of each engine process every 0.5
seconds. The table gives the median of the 5 runs, in cores.

| Engine | Use case | Ingestion | Share of ingestion on both cores | Queries |
| --- | --- | --- | --- | --- |
| PulseTen (C) | `cpu-only` | 1.72 | 39% | 1.71 |
| PulseTen (C) | `devops` | 1.69 | 45% | 1.68 |
| PulseTen (Go) | `cpu-only` | 1.78 | 46% | 1.60 |
| PulseTen (Go) | `devops` | 1.72 | 46% | 1.56 |
| Prometheus TSDB | `cpu-only` | 1.38 | 0% | 1.00 |
| Prometheus TSDB | `devops` | 1.30 | 16% | 1.00 |
| SQLite | `cpu-only` | 0.90 | 0% | 0.99 |
| SQLite | `devops` | 0.48 | 0% | 0.97 |

No engine keeps both cores busy all the time: each writes from one thread and
runs its queries one at a time. PulseTen spends the second core on its
background flush and on DuckDB's parallel scans, Prometheus on compaction and
garbage collection while it ingests, and a PromQL query and SQLite run on one
thread.
