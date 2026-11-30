# Benchmark

This benchmark compares PulseTen with Prometheus TSDB and SQLite on the TSBS
`cpu-only` use case: host metrics from 100 and 1,000 hosts, each reporting ten
CPU usage fields every 10 seconds for 3 days. The data and the queries both
come from the TSBS generators, with a fixed seed. Each engine ingests the data
in bulk, then answers 20 queries of each of the 16 TSBS query types.

![TSBS cpu-only ingestion, disk usage and query latency at 100 and 1,000 hosts](assets/benchmark-tsbs.svg)

## Summary

- **Ingestion at the page cache.** At 100 hosts PulseTen writes 4.5 to 5 times
  as many rows per second as Prometheus TSDB and 2.8 to 2.9 times as many as
  SQLite, through its C API and its Go bindings alike. At 1,000 hosts it writes
  1.8 times as many as Prometheus TSDB through its C API and 1.3 times through
  its Go bindings, and 10 and 7 times as many as SQLite.
- **Ingestion with every batch durable.** At 1,000 hosts PulseTen writes 21%
  fewer rows per second than at the page cache through its C API, and 27% fewer
  through its Go bindings: 9 and 6 times as many as SQLite. Prometheus TSDB
  cannot sync each commit.
- **Disk usage.** PulseTen and Prometheus TSDB need about the same space: from
  11% less to 3% more at 100 hosts, and 7% to 11% more at 1,000 hosts. Both use
  about a sixth of SQLite's space. With every batch durable, PulseTen's size
  varies between runs, from 57 to 80 MiB at 100 hosts.
- **Queries across many hosts.** At 1,000 hosts, on queries over 32 hosts or
  more except `lastpoint`, PulseTen answers 4.5 to 34 times faster than
  Prometheus TSDB. It is 26 to 260 times faster than SQLite through its C API
  and 9 to 260 times through its Go bindings.
- **Single-host queries.** On the `single-groupby` queries of one host,
  Prometheus TSDB answers in 0.04 to 1.4 ms and SQLite in 0.1 to 1.9 ms, while
  PulseTen takes 1.8 to 7.8 ms. On `high-cpu-1` at 1,000 hosts PulseTen takes
  14 ms, against 1.8 ms for SQLite.
- **The latest row of every host.** At 1,000 hosts PulseTen takes 2.8 s and
  SQLite 5.3 s; at 100 hosts both take 0.25 to 0.27 s.

## Setup

### Engines

| Engine | Version | Interface | Layout |
| --- | --- | --- | --- |
| PulseTen | `main` branch | C API and Go bindings | 24-hour partitions |
| Prometheus TSDB | v0.316.0 | Go library with its PromQL engine | 2-hour head blocks, compacted up to 24 hours |
| SQLite | 3.54.1, through `mattn/go-sqlite3` | Go `database/sql` with prepared statements | One `WITHOUT ROWID` table keyed by `(hostname, time)`, and an index on `time` |

PulseTen runs twice, through its C API and through its Go bindings, so that it
also meets the two Go engines on their own terms. SQLite has the indexes TSBS
creates for TimescaleDB, and a 256 MiB page cache. DuckDB is left out: it is
where PulseTen keeps its data, not an alternative to it.

### Durability

Ingestion runs in two groups. In the first, every engine acknowledges a write as
soon as it reaches the operating system's page cache: a process crash loses
nothing, and a power loss may lose recent writes. In the second, every batch
survives a power loss before it is acknowledged. The queries run on the
databases of the first group.

| Engine | Page cache | Every batch durable |
| --- | --- | --- |
| PulseTen | Default options, `m_wal_sync = 0` | `m_wal_sync = 1` |
| Prometheus TSDB | Default options | Not available: commits cannot be synced |
| SQLite | `journal_mode = WAL` and `synchronous = NORMAL` | `synchronous = FULL`, `fullfsync` and `checkpoint_fullfsync` |

On macOS `fsync` does not flush the drive's cache, so the second group uses
`F_FULLFSYNC`, which PulseTen calls by itself and SQLite calls with `fullfsync`.

In the first group the engines still sync in the background. PulseTen syncs its
WAL before each flush, so that the log always covers what storage holds, and
its internal DuckDB syncs each flush. Prometheus syncs finished WAL segments and
the blocks it writes during compaction, and SQLite syncs at checkpoints.

### Data

`tsbs_generate_data --use-case=cpu-only --seed=123`, 3 days from 2016-01-01
UTC at a 10-second interval. Each row carries ten tags, `hostname`, `region`,
`datacenter`, `rack`, `os`, `arch`, `team`, `service`, `service_version` and
`service_environment`, and ten integer fields, `usage_user` to
`usage_guest_nice`.

| Scale | Rows | Values |
| --- | --- | --- |
| 100 hosts | 2,592,000 | 25,920,000 |
| 1,000 hosts | 25,920,000 | 259,200,000 |

PulseTen and SQLite store the fields as 64-bit integers; Prometheus stores
every sample as a 64-bit float. Every engine reads the same pre-generated file,
and reading it is not timed.

### Ingestion

Rows arrive in time order, 10,000 at a time. A batch is one `pulseten_write`
call, one Prometheus appender commit, or one SQLite transaction. Prometheus
keeps each field of each host as a series of its own, so for it a batch holds
100,000 samples.

Prometheus compacts its head into a block once the head spans one and a half
blocks, the condition it uses in normal operation. Because 3 days of data
arrive here in under a minute, all of that compaction falls within the
measured ingestion instead of spreading over two-hour intervals.

Each run reports two times:

- **Ingest**: from the first write until the last one returns.
- **Stored**: until every row has reached its final storage and the database
  has closed. For PulseTen this includes the background flush into DuckDB, and
  for SQLite a WAL checkpoint.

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

PulseTen and SQLite run the SQL that TSBS generates for TimescaleDB, rewritten
for each dialect. Prometheus runs the PromQL that TSBS generates, as range
queries. Three adjustments make every engine compute the same result:

- Queries that group into time buckets have their start and end rounded down to
  a bucket boundary, and Prometheus evaluates each bucket 1 ms before it ends,
  so that SQL buckets and PromQL windows cover the same rows.
- PromQL drops the metric name inside functions and cannot group by it, so a
  query over several fields runs as one PromQL query per field, and the
  reported time is their sum.
- `high-cpu-*`, `groupby-orderby-limit` and `lastpoint` have no PromQL form in
  TSBS, so Prometheus answers 12 of the 16 types.

After ingestion the database is reopened and its files are read once, so that
every engine starts from a warm page cache. Each type then runs once untimed
and 20 times for measurement; the mean is reported.

Every result is checked against PulseTen through its C API, by row count and
the sum of its values. In every run, all 320 results from the Go bindings and
SQLite match, and so do all 240 from Prometheus.

### Environment

An Apple M1 with 8 cores and 16 GB of memory, running macOS 15.7.7, Apple clang
16.0.0 and Go 1.27.1. Each engine runs in-process, one at a time, on a desktop
with its usual applications open. Each run starts once the one-minute load
average is below 6, or after waiting 5 minutes. Prometheus TSDB and SQLite
ran in one session. PulseTen ran in a second session the same night, together
with SQLite's 1,000-host queries, since in the first session SQLite had read
part of its 3.4 GB database from disk.

## Results

The 100-host scale runs twice, shown as `first / second`; the 1,000-host scale
runs once.

### Ingestion at the page cache

100 hosts:

| Engine | Rows per second | Ingest (s) | Stored (s) | Disk (MiB) |
| --- | --- | --- | --- | --- |
| PulseTen (C) | 665,909 / 669,720 | 3.9 / 3.9 | 4.3 / 4.5 | 50.5 / 50.3 |
| PulseTen (Go) | 649,893 / 642,655 | 4.0 / 4.0 | 4.7 / 4.8 | 57.5 / 57.8 |
| Prometheus TSDB | 134,837 / 142,194 | 19.2 / 18.2 | 19.2 / 18.2 | 56.3 / 56.3 |
| SQLite | 230,374 / 233,452 | 11.2 / 11.1 | 11.3 / 11.1 | 336.5 / 336.5 |

1,000 hosts:

| Engine | Rows per second | Ingest (s) | Stored (s) | Disk (MiB) |
| --- | --- | --- | --- | --- |
| PulseTen (C) | 873,524 | 29.7 | 31.1 | 544.8 |
| PulseTen (Go) | 645,081 | 40.2 | 41.5 | 563.8 |
| Prometheus TSDB | 479,742 | 54.0 | 54.1 | 507.4 |
| SQLite | 88,641 | 292.4 | 292.4 | 3,424.5 |

### Ingestion with every batch durable

100 hosts:

| Engine | Rows per second | Ingest (s) | Stored (s) | Disk (MiB) |
| --- | --- | --- | --- | --- |
| PulseTen (C) | 701,709 / 630,417 | 3.7 / 4.1 | 5.1 / 4.9 | 80.3 / 58.5 |
| PulseTen (Go) | 489,564 / 508,139 | 5.3 / 5.1 | 6.0 / 5.7 | 57.0 / 58.0 |
| SQLite | 189,801 / 191,439 | 13.7 / 13.5 | 13.7 / 13.6 | 336.8 / 336.8 |

1,000 hosts:

| Engine | Rows per second | Ingest (s) | Stored (s) | Disk (MiB) |
| --- | --- | --- | --- | --- |
| PulseTen (C) | 692,138 | 37.5 | 38.7 | 576.3 |
| PulseTen (Go) | 470,331 | 55.1 | 55.8 | 567.5 |
| SQLite | 75,009 | 345.6 | 345.6 | 3,424.7 |

### Query latency

100 hosts:

| Query type | PulseTen (C) | PulseTen (Go) | Prometheus TSDB | SQLite |
| --- | --- | --- | --- | --- |
| `single-groupby-1-1-1` | 2.1 / 1.8 | 1.8 / 2.0 | 0.04 / 0.04 | 0.10 / 0.10 |
| `single-groupby-1-1-12` | 2.6 / 2.6 | 2.6 / 3.3 | 0.27 / 0.31 | 1.1 / 1.1 |
| `single-groupby-1-8-1` | 2.6 / 2.3 | 2.2 / 2.6 | 0.20 / 0.20 | 0.69 / 0.65 |
| `single-groupby-5-1-1` | 2.5 / 2.1 | 2.1 / 2.7 | 0.18 / 0.19 | 0.15 / 0.15 |
| `single-groupby-5-1-12` | 3.6 / 3.6 | 3.4 / 4.5 | 1.4 / 1.4 | 1.8 / 1.7 |
| `single-groupby-5-8-1` | 3.1 / 2.7 | 2.5 / 3.4 | 0.98 / 1.0 | 0.99 / 0.98 |
| `cpu-max-all-1` | 5.0 / 5.0 | 4.6 / 4.8 | 1.3 / 1.3 | 1.5 / 1.4 |
| `cpu-max-all-8` | 5.2 / 6.2 | 5.0 / 5.7 | 9.2 / 9.1 | 11.1 / 10.9 |
| `cpu-max-all-32-24` | 9.9 / 10.3 | 8.9 / 9.3 | 115 / 114 | 145 / 142 |
| `double-groupby-1` | 5.7 / 5.9 | 5.7 / 6.4 | 16.4 / 16.5 | 539 / 458 |
| `double-groupby-5` | 7.7 / 7.6 | 7.5 / 8.7 | 82.1 / 82.0 | 522 / 490 |
| `double-groupby-all` | 9.0 / 9.9 | 9.4 / 10.1 | 165 / 164 | 568 / 535 |
| `high-cpu-1` | 4.1 / 4.1 | 4.6 / 4.3 | — | 1.2 / 1.1 |
| `high-cpu-all` | 12.4 / 11.9 | 42.8 / 42.6 | — | 341 / 364 |
| `groupby-orderby-limit` | 9.0 / 9.1 | 8.3 / 8.4 | — | 1,053 / 971 |
| `lastpoint` | 258 / 249 | 252 / 260 | — | 268 / 263 |

1,000 hosts:

| Query type | PulseTen (C) | PulseTen (Go) | Prometheus TSDB | SQLite |
| --- | --- | --- | --- | --- |
| `single-groupby-1-1-1` | 2.5 | 2.3 | 0.04 | 0.15 |
| `single-groupby-1-1-12` | 5.3 | 4.9 | 0.28 | 1.9 |
| `single-groupby-1-8-1` | 3.1 | 2.8 | 0.20 | 1.3 |
| `single-groupby-5-1-1` | 3.1 | 2.7 | 0.19 | 0.16 |
| `single-groupby-5-1-12` | 7.7 | 7.8 | 1.4 | 1.8 |
| `single-groupby-5-8-1` | 3.9 | 4.0 | 1.0 | 1.1 |
| `cpu-max-all-1` | 9.7 | 10.3 | 1.3 | 44.1 |
| `cpu-max-all-8` | 9.7 | 9.8 | 9.4 | 56.6 |
| `cpu-max-all-32-24` | 26.1 | 25.7 | 118 | 677 |
| `double-groupby-1` | 26.5 | 27.1 | 174 | 6,966 |
| `double-groupby-5` | 35.8 | 38.2 | 837 | 5,750 |
| `double-groupby-all` | 48.7 | 53.6 | 1,680 | 6,468 |
| `high-cpu-1` | 13.9 | 14.2 | — | 1.8 |
| `high-cpu-all` | 102 | 447 | — | 4,110 |
| `groupby-orderby-limit` | 50.0 | 49.5 | — | 12,288 |
| `lastpoint` | 2,831 | 2,848 | — | 5,300 |
