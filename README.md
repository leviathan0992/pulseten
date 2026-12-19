<div align="center">

<h1>PulseTen</h1>

<p><b>The embedded time-series database built on DuckDB.</b></p>

<p>
<a href="https://github.com/leviathan0992/pulseten/actions/workflows/ci.yml"><img src="https://github.com/leviathan0992/pulseten/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
<a href="https://github.com/leviathan0992/pulseten/tags"><img src="https://img.shields.io/github/v/tag/leviathan0992/pulseten?filter=v*&sort=semver&include_prereleases&label=version" alt="Version"></a>
<a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue.svg" alt="License: Apache-2.0"></a>
</p>

<p>English | <a href="README.zh-CN.md">简体中文</a></p>

<br>

<img src="docs/assets/features.en.svg" width="720" alt="TSDB-like: time-series model, time partitions · SQLite-like: in-process, zero deployment · DuckDB-like: columnar, vectorized">

</div>

## Overview

PulseTen is an embedded time-series database built on [DuckDB](https://duckdb.org). Time-series data is written through a native API, and SQL tables are used through SQL. Like SQLite, it runs inside your process, with no server to deploy.

> [!NOTE]
> PulseTen's first stable release is 0.1.0. Until then, each 0.1.0-rc.N release candidate may change the API or the on-disk format; the [changelog](CHANGELOG.md) describes every such change.

## Features

- **Time-series and SQL tables, one database.** Metrics are written to time-series tables through a native API; hosts, devices and other reference data live in SQL tables with ACID transactions. A single SQL query joins both, with no data movement.
- **Fast ingestion.** A write appends one batch to the write-ahead log and to a columnar memtable; a background thread flushes it into DuckDB in bulk.
- **Real-time.** Writes are queryable as soon as they return; every query reads stored and in-memory data as one consistent snapshot.
- **Time partitioning.** Partition duration is configurable and defaults to 24 hours. Queries can prune partitions based on time filters, and retention drops expired partitions whole.
- **Compact storage.** Flushed data is kept in DuckDB's columnar format, where each column is compressed with lightweight encodings such as RLE, bit-packing, dictionary/FSST and ALP for floating-point values.
- **Crash recovery.** Time-series writes are group-committed to a write-ahead log and replayed on open, so a process crash loses nothing. By default a power loss may lose the most recent writes; optional WAL sync makes each write durable before it returns.
- **Embeddable, from C, C++ and Go.** A single header and a self-contained static library, with native Go bindings.

## Architecture

```mermaid
%%{init: {"flowchart": {"subGraphTitleMargin": {"top": 12, "bottom": 8}}}}%%
flowchart LR
  write(["pulseten_write"]) -- Time Series --> wal

  subgraph engine ["PulseTen"]
    direction LR
    wal["WAL"] --> mem["Memtable"]
  end

  subgraph duckdb ["DuckDB"]
    direction TB
    part[("Time partitions")]
    rel[("SQL tables")]
  end

  mem -- "Flush (Appender)" --> part
  exec(["pulseten_exec"]) -- SQL --> rel

  style engine fill:none,stroke:#8b949e,stroke-dasharray:4 3,color:#8b949e
  style duckdb fill:none,stroke:#8b949e,stroke-dasharray:4 3,color:#8b949e
```

Time-series writes go to the WAL and the memtable, which a background thread flushes into hour-aligned DuckDB partitions. SQL tables are native DuckDB tables. Each query reads the partitions, the SQL tables and the memtable as one snapshot.

## Performance

PulseTen is compared with Prometheus TSDB and SQLite on the TSBS `cpu-only` use case: 100 hosts reporting ten CPU usage fields every 10 seconds for 3 days, about 2.6 million rows, with every engine pinned to the same two physical cores of an Intel Core i7-8750H. Each engine ingests the data in bulk, then answers queries over one host, a few hosts, and every host. The chart shows four of the 16 TSBS query types, chosen from those every engine answers.

![Ingestion throughput, disk usage and query latency at 100 hosts on two cores](docs/assets/benchmark.svg)

See [docs/benchmark.md](docs/benchmark.md) for the setup and the full results, including all 16 query types and the TSBS `devops` use case.

## Example

```cpp
#include "pulseten.h"

#include <cstdio>

int main() {
  pulseten_db_t *db = nullptr;
  pulseten_open("./metrics", nullptr, &db);

  /* cpu,host=web-1 usage=12.5 at 2026-01-01 00:00 UTC. The cpu table and
  its columns are created by the write itself. */
  pulseten_tag_t   tag   = {"host", 4, "web-1", 5};
  pulseten_field_t field = {"usage", 5, PULSETEN_TYPE_DOUBLE, {.m_double = 12.5}};
  pulseten_point_t point = {1767225600000000LL, &tag, 1, &field, 1};
  pulseten_write(db, "cpu", &point, 1);

  /* The write is visible to queries as soon as it returns. */
  pulseten_result_t *result = nullptr;
  pulseten_query(db,
                 "SELECT host, avg(usage) FROM cpu "
                 "WHERE time >= TIMESTAMP '2026-01-01' "
                 "GROUP BY host",
                 &result);

  uint32_t n = 0;
  while (pulseten_result_fetch(result, &n) == PULSETEN_OK && n > 0) {
    for (uint32_t r = 0; r < n; r++) {
      printf("%s %.2f\n", pulseten_result_varchar(result, 0, r, nullptr),
             pulseten_result_double(result, 1, r));
    }
  }

  pulseten_result_destroy(result);
  pulseten_close(db);

  return (0);
}
```

The same flow in Go:

```go
db, err := pulseten.Open("./metrics", nil)
if err != nil {
	return err
}
defer db.Close()

// The cpu table and its columns are created by the write itself.
if err := db.Write("cpu", pulseten.Point{
	Time:   time.Now(),
	Tags:   []pulseten.Tag{{Name: "host", Value: "web-1"}},
	Fields: []pulseten.Field{{Name: "usage", Value: 12.5}},
}); err != nil {
	return err
}

rows, err := db.Query(
	`SELECT host, avg(usage) FROM cpu WHERE time >= $1 GROUP BY host`,
	time.Now().Add(-time.Hour))
if err != nil {
	return err
}
defer rows.Close()

for rows.Next() {
	fmt.Println(rows.String(0), rows.Float64(1))
}
return rows.Err()
```

See [examples/quickstart.cc](examples/quickstart.cc) and [examples/quickstart.go](examples/quickstart.go) for complete programs with error handling.

## Installation

### Go

```bash
go get github.com/leviathan0992/pulseten/go
```

On the platforms below, the package uses prebuilt static libraries of PulseTen and DuckDB, so neither is compiled. It requires Go 1.22+, and a C/C++ compiler to link the libraries, such as `g++` on Linux or the Xcode command line tools on macOS.

| Platform | Build command |
| --- | --- |
| macOS 12+ on Apple silicon | `go build` |
| Linux on x86-64 or ARM64, glibc | `go build` |
| Linux on x86-64 or ARM64, musl (such as Alpine) | `go build -tags pulseten_use_musl` |
| Others | `go build`, after [building from source](#building-from-source) |

On other platforms, the package links a PulseTen built from source, found through pkg-config. Build and install it first, then point pkg-config at it:

```bash
export PKG_CONFIG_PATH=/opt/pulseten/lib/pkgconfig
go build
```

### C and C++

[Build from source](#building-from-source), then compile with the flags from pkg-config:

```bash
export PKG_CONFIG_PATH=/opt/pulseten/lib/pkgconfig
c++ -std=c++20 app.cc $(pkg-config --cflags --libs pulseten) -o app
```

## Building from Source

Building requires CMake 3.24+, Ninja and a C++20 compiler. Linux and macOS are tested.

```bash
git submodule update --init third_party/duckdb
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build && ctest --test-dir build
cmake --install build --prefix /opt/pulseten
```

This installs `pulseten.h` and `libpulseten.a`, a static library that includes DuckDB, with a CMake package (`PulseTen::pulseten`) and a pkg-config file (`pulseten.pc`).

On platforms with prebuilt libraries, Go uses those by default. To use your own build instead, for example a modified or debug one, build with the tag `pulseten_use_pkgconfig`:

```bash
export PKG_CONFIG_PATH=/opt/pulseten/lib/pkgconfig
go build -tags pulseten_use_pkgconfig
```

To test the default Go linker with local archives, create a workspace at the repository root. For example, on macOS arm64:

```sh
cmake --build build --target pulseten_go_archives
python3 scripts/go_module.py darwin-arm64 build/go-archives build/go-module/darwin-arm64
go work init ./go ./build/go-module/darwin-arm64
(cd go && go test ./...)
```

After native changes, rerun the build and packaging commands. An existing workspace can add the two modules with `go work use`.

## Documentation

- [docs/guide.md](docs/guide.md): The user guide, covering the data model, writing, querying, SQL tables, retention, durability and operation.
- [include/pulseten.h](include/pulseten.h): The complete C API reference, covering durability, recovery, locking and memory limits.
- [go/](go): The Go package; run `go doc -all` there for its full API.
- [docs/benchmark.md](docs/benchmark.md): Benchmark setup and full results.
- [CHANGELOG.md](CHANGELOG.md): Changes in each release.

## License

[Apache License 2.0](LICENSE)
