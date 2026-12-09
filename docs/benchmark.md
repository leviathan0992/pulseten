# Benchmark

This benchmark compares PulseTen with Prometheus TSDB and SQLite on the TSBS
`cpu-only` use case: host metrics from 100 hosts, each reporting ten CPU usage
fields every 10 seconds for 3 days. The data and the queries both come from
the TSBS generators, with a fixed seed. Each engine ingests the data in bulk,
then answers 20 queries of each of the 16 TSBS query types.

Every engine runs on the same two cores of an Intel Celeron J1900, with the
rest of the system moved to the other two, so that each one gets the same CPU
budget.

![TSBS cpu-only ingestion, disk usage and query latency at 100 hosts on two cores of an Intel Celeron J1900](assets/benchmark-tsbs.svg)

## Summary

- **Ingestion.** PulseTen writes 13% more rows per second than Prometheus TSDB
  through its Go bindings and 16% more through its C API, and 6.6 to 6.8 times
  as many as SQLite. The Go bindings are within 3% of the C API.
- **Disk usage.** PulseTen needs 70 to 71 MiB, about 1.9 times Prometheus
  TSDB's 38 MiB and about an eighth of SQLite's 528 MiB.
- **Queries across many hosts.** On queries over 32 hosts or more, PulseTen
  answers 1.9 to 10.6 times faster than Prometheus TSDB and 6 to 39 times
  faster than SQLite. `double-groupby-all` takes 102 to 106 ms, against
  1,087 ms for Prometheus TSDB and 2,957 ms for SQLite.
- **Single-host queries.** On the `single-groupby` queries of one host,
  Prometheus TSDB answers in 0.33 to 7.6 ms and SQLite in 0.83 to 13 ms, while
  PulseTen takes 12 to 34 ms. On `high-cpu-1` PulseTen takes 27 to 29 ms,
  against 9.7 ms for SQLite.
- **Large results through Go.** `high-cpu-all` returns many rows; PulseTen
  takes 111 ms through its C API and 283 ms through its Go bindings, which read
  the result row by row.

## Setup

### Engines

| Engine | Version | Interface | Layout |
| --- | --- | --- | --- |
| PulseTen | `main` branch at `6b3d827`, DuckDB v2.0.1 | C API, and Go bindings with `WriteFloat64` | Default options |
| Prometheus TSDB | v0.316.0 | Go library with its PromQL engine | 2-hour head blocks, compacted up to 24 hours |
| SQLite | 3.54.1, through `mattn/go-sqlite3` v1.14.53 | Go `database/sql` with prepared statements | One `WITHOUT ROWID` table keyed by `(hostname, time)`, and an index on `time` |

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
While the benchmark runs, other processes use about 0.03 of a core on cores 2
and 3.

Each engine gets two threads: `GOMAXPROCS=2`, two DuckDB threads for PulseTen
and `PRAGMA threads = 2` for SQLite. Each engine also gets 1 GiB for its own
use: PulseTen's memtable and DuckDB buffer manager together, SQLite's page
cache, and the Go heap limit.

### Data

`tsbs_generate_data --use-case=cpu-only --seed=123`, 3 days from 2016-01-01
UTC at a 10-second interval: 2,592,000 rows and 25,920,000 values. Each row
carries ten tags, `hostname`, `region`, `datacenter`, `rack`, `os`, `arch`,
`team`, `service`, `service_version` and `service_environment`, and ten fields,
`usage_user` to `usage_guest_nice`.

Every engine stores the fields as 64-bit floats, the only type Prometheus
stores. Every engine reads the same pre-generated file, mapped and faulted in
before timing.

### Ingestion

Rows arrive in time order, 10,000 at a time. A batch is one write call, one
Prometheus appender commit, or one SQLite transaction. Prometheus keeps each
field of each host as a series of its own, so for it a batch holds 100,000
samples. Building an engine's input from the data is timed.

Throughput is measured from the first write until the last one returns.
Prometheus compacts its head in the background while it ingests, as it does in
service; because 3 days of data arrive within seconds, that compaction falls
within the measured time instead of spreading over two-hour intervals.

### Queries

`tsbs_generate_queries` with the same seed generates 20 queries of each type.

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
the sum of its values. All 6,000 results of the benchmark match.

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

The harness is `bench/tsbs/run.py`, run with `--scales 100 --threads 2
--runs 5 --modes page-cache`. The machine has too little memory for the
1,000-host scale.

## Results

### Ingestion

| Engine | Rows per second | Disk (MiB) | Peak RSS (MiB) |
| --- | --- | --- | --- |
| PulseTen (C) | 161,507 [157,548 – 162,633] | 70.0 [64.8 – 73.8] | 657 [641 – 669] |
| PulseTen (Go) | 156,789 [156,111 – 160,373] | 71.3 [68.3 – 71.3] | 734 [723 – 746] |
| Prometheus TSDB | 138,728 [137,857 – 139,652] | 37.8 [36.6 – 37.8] | 363 [361 – 365] |
| SQLite | 23,729 [23,659 – 23,803] | 528 [528 – 528] | 843 [842 – 889] |

### Query latency

Milliseconds.

| Query type | PulseTen (C) | PulseTen (Go) | Prometheus TSDB | SQLite |
| --- | --- | --- | --- | --- |
| `single-groupby-1-1-1` | 12.0 [11.7 – 12.1] | 11.8 [11.7 – 12.2] | 0.33 [0.33 – 0.35] | 0.83 [0.82 – 0.83] |
| `single-groupby-1-1-12` | 19.6 [19.5 – 20.7] | 20.3 [20.2 – 21.5] | 1.72 [1.71 – 1.78] | 8.68 [8.62 – 8.71] |
| `single-groupby-1-8-1` | 14.9 [14.6 – 15.3] | 15.0 [14.4 – 16.5] | 1.30 [1.29 – 1.33] | 3.72 [3.71 – 3.72] |
| `single-groupby-5-1-1` | 14.8 [14.5 – 15.1] | 15.0 [14.8 – 15.1] | 1.02 [1.02 – 1.09] | 1.22 [1.22 – 1.23] |
| `single-groupby-5-1-12` | 31.7 [31.3 – 33.5] | 34.3 [33.1 – 34.8] | 7.65 [7.63 – 7.68] | 13.1 [13.1 – 13.2] |
| `single-groupby-5-8-1` | 18.1 [17.9 – 18.5] | 18.0 [17.7 – 18.6] | 5.67 [5.66 – 5.74] | 5.70 [5.69 – 5.71] |
| `cpu-max-all-1` | 37.2 [36.6 – 37.3] | 37.2 [36.8 – 37.4] | 6.26 [6.24 – 6.28] | 7.15 [7.12 – 7.19] |
| `cpu-max-all-8` | 48.3 [47.8 – 49.3] | 48.2 [47.0 – 48.8] | 51.5 [50.7 – 52.8] | 58.9 [58.6 – 64.4] |
| `cpu-max-all-32-24` | 128 [125 – 129] | 128 [127 – 132] | 647 [645 – 647] | 776 [764 – 811] |
| `double-groupby-1` | 55.7 [54.9 – 56.3] | 56.2 [55.8 – 56.8] | 109 [108 – 109] | 2,195 [2,180 – 2,248] |
| `double-groupby-5` | 76.1 [75.5 – 76.2] | 77.6 [76.3 – 78.4] | 545 [542 – 548] | 2,601 [2,523 – 2,625] |
| `double-groupby-all` | 102 [102 – 103] | 106 [105 – 107] | 1,087 [1,086 – 1,093] | 2,957 [2,874 – 2,996] |
| `high-cpu-1` | 26.6 [26.1 – 26.7] | 29.3 [27.7 – 30.0] | — | 9.73 [9.65 – 9.80] |
| `high-cpu-all` | 111 [108 – 113] | 283 [281 – 289] | — | 1,810 [1,789 – 1,834] |
| `groupby-orderby-limit` | 98.3 [92.3 – 99.4] | 98.6 [97.6 – 99.2] | — | 3,472 [3,463 – 3,517] |
| `lastpoint` | 59.9 [58.4 – 61.5] | 60.7 [59.4 – 62.4] | — | 969 [967 – 973] |

### CPU usage

A sampler on core 0 reads the CPU time of each engine process every 0.5
seconds. The table gives the median of the 5 runs, in cores.

| Engine | Ingestion | Share of ingestion on both cores | Queries |
| --- | --- | --- | --- |
| PulseTen (C) | 1.60 | 34% | 1.67 |
| PulseTen (Go) | 1.61 | 39% | 1.55 |
| Prometheus TSDB | 1.39 | 0% | 1.00 |
| SQLite | 0.91 | 0% | 0.99 |

No engine keeps both cores busy: each writes from one thread and runs its
queries one at a time. PulseTen spends the second core on its background flush
and on DuckDB's parallel scans, Prometheus on compaction and garbage collection
while it ingests, and a PromQL query and SQLite run on one thread.
