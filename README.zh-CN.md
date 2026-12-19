<div align="center">

<h1>PulseTen</h1>

<p><b>基于 DuckDB 的嵌入式时序数据库。</b></p>

<p>
<a href="https://github.com/leviathan0992/pulseten/actions/workflows/ci.yml"><img src="https://github.com/leviathan0992/pulseten/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
<a href="https://github.com/leviathan0992/pulseten/tags"><img src="https://img.shields.io/github/v/tag/leviathan0992/pulseten?filter=v*&sort=semver&include_prereleases&label=version" alt="Version"></a>
<a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue.svg" alt="License: Apache-2.0"></a>
</p>

<p><a href="README.md">English</a> | 简体中文</p>

<br>

<img src="docs/assets/features.svg" width="720" alt="TSDB-like 支持时序数据模型 · 时间分区 · SQLite-like 进程内嵌入 · 零部署 · DuckDB-like 列式存储 · 向量化执行">

</div>

## 简介

PulseTen 是一个基于 [DuckDB](https://duckdb.org) 的嵌入式时序数据库。时序数据通过原生 API 写入，SQL 表通过 SQL 读写。与 SQLite 一样，它运行在应用进程内，无需额外部署服务。

> [!NOTE]
> PulseTen 的首个正式版本是 0.1.0。在此之前，每个 0.1.0-rc.N 候选版本都可能改变 API 或磁盘格式，每一处这样的变化都会写在 [CHANGELOG](CHANGELOG.md) 中。

## 特性

- **时序表与 SQL 表，同一个数据库**：指标通过原生 API 写入时序表；主机、设备等维度数据存放在支持 ACID 事务的 SQL 表中。一条 SQL 即可关联两者，无需搬运数据。
- **写入快**：一次写入只需将一批数据追加到预写日志和列式 memtable，再由后台线程批量落盘到 DuckDB。
- **实时**：写入返回后即可查询；每条查询都在同一个一致性快照中读取已落盘和内存中的数据。
- **时间分区**：时序数据按时间分区，默认每个分区 24 小时，分区时长可配置。查询可根据时间条件裁剪分区，过期分区按保留期整块删除。
- **紧凑存储**：落盘数据采用 DuckDB 的列式存储，每列按数据特征选用 RLE、位压缩、字典/FSST，以及针对浮点数的 ALP 等轻量编码。
- **崩溃恢复**：时序写入通过组提交记入预写日志（WAL），打开数据库时重放，进程崩溃不丢数据。默认情况下，断电可能丢失最近的写入；开启 WAL 同步后，每次写入在返回前完成持久化。
- **可嵌入，支持 C、C++ 和 Go**：一个头文件，一个自包含的静态库，并提供原生 Go 绑定。

## 架构

```mermaid
%%{init: {"flowchart": {"subGraphTitleMargin": {"top": 12, "bottom": 8}}}}%%
flowchart LR
  write(["pulseten_write"]) -- 时序 --> wal

  subgraph engine ["PulseTen"]
    direction LR
    wal["WAL"] --> mem["Memtable"]
  end

  subgraph duckdb ["DuckDB"]
    direction TB
    part[("时间分区")]
    rel[("SQL 表")]
  end

  mem -- "落盘（Appender）" --> part
  exec(["pulseten_exec"]) -- SQL --> rel

  style engine fill:none,stroke:#8b949e,stroke-dasharray:4 3,color:#8b949e
  style duckdb fill:none,stroke:#8b949e,stroke-dasharray:4 3,color:#8b949e
```

时序写入进入 WAL 和 memtable，由后台线程落盘到按小时对齐的 DuckDB 分区。SQL 表即原生 DuckDB 表。每条查询把分区、SQL 表和 memtable 作为同一个快照读取。

## 性能

PulseTen 与 Prometheus TSDB 和 SQLite 在 TSBS `cpu-only` 场景下进行了对比：100 台主机每 10 秒上报 10 个 CPU 使用率指标，持续 3 天，共约 260 万行，所有引擎都绑定在 Intel Core i7-8750H 的同一对物理核心上。各引擎先批量写入，再分别查询单台主机、少量主机和全部主机。图中从所有引擎都支持的查询里选了 4 类（TSBS 共 16 类）。

![100 台主机、2 个核下的写入吞吐、磁盘占用和查询延迟](docs/assets/benchmark.svg)

测试环境和完整结果见 [docs/benchmark.md](docs/benchmark.md)，包括全部 16 类查询和 TSBS `devops` 场景。

## 示例

```cpp
#include "pulseten.h"

#include <cstdio>

int main() {
  pulseten_db_t *db = nullptr;
  pulseten_open("./metrics", nullptr, &db);

  /* cpu,host=web-1 usage=12.5，时间为 2026-01-01 00:00 UTC。cpu 表及其列
  由这次写入自动创建。 */
  pulseten_tag_t   tag   = {"host", 4, "web-1", 5};
  pulseten_field_t field = {"usage", 5, PULSETEN_TYPE_DOUBLE, {.m_double = 12.5}};
  pulseten_point_t point = {1767225600000000LL, &tag, 1, &field, 1};
  pulseten_write(db, "cpu", &point, 1);

  /* 写入返回后即可被查询到。 */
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

在 Go 中是同样的流程：

```go
db, err := pulseten.Open("./metrics", nil)
if err != nil {
	return err
}
defer db.Close()

// cpu 表及其列由这次写入自动创建。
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

含错误处理的完整程序见 [examples/quickstart.cc](examples/quickstart.cc) 和 [examples/quickstart.go](examples/quickstart.go)。

## 安装

### Go

```bash
go get github.com/leviathan0992/pulseten/go
```

在下表列出的平台上，Go 包使用预编译好的 PulseTen 和 DuckDB 静态库，不会编译它们。需要 Go 1.22+，以及用于链接的 C/C++ 编译器，例如 Linux 上的 `g++`，macOS 上的 Xcode 命令行工具。

| 平台 | 编译命令 |
| --- | --- |
| macOS 12+，Apple 芯片 | `go build` |
| Linux x86-64 或 ARM64，glibc | `go build` |
| Linux x86-64 或 ARM64，musl（如 Alpine） | `go build -tags pulseten_use_musl` |
| 其他平台 | [从源码构建](#从源码构建)后 `go build` |

在其他平台上，Go 包通过 pkg-config 链接从源码构建的 PulseTen。先构建并安装，再让 pkg-config 找到它：

```bash
export PKG_CONFIG_PATH=/opt/pulseten/lib/pkgconfig
go build
```

### C 和 C++

[从源码构建](#从源码构建)后，用 pkg-config 给出的参数编译：

```bash
export PKG_CONFIG_PATH=/opt/pulseten/lib/pkgconfig
c++ -std=c++20 app.cc $(pkg-config --cflags --libs pulseten) -o app
```

## 从源码构建

需要 CMake 3.24+、Ninja 和支持 C++20 的编译器，已在 Linux 和 macOS 上测试。

```bash
git submodule update --init third_party/duckdb
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build && ctest --test-dir build
cmake --install build --prefix /opt/pulseten
```

安装后得到 `pulseten.h` 和 `libpulseten.a`（包含 DuckDB 的静态库），以及 CMake 包（`PulseTen::pulseten`）和 pkg-config 文件（`pulseten.pc`）。

在有预编译库的平台上，Go 默认使用预编译库。如需改用自己构建的库，例如修改过的或调试版本，用标签 `pulseten_use_pkgconfig` 编译：

```bash
export PKG_CONFIG_PATH=/opt/pulseten/lib/pkgconfig
go build -tags pulseten_use_pkgconfig
```

要用本地静态库测试 Go 默认链接方式，可以在仓库根目录创建 Go 工作区。以 macOS arm64 为例：

```sh
cmake --build build --target pulseten_go_archives
python3 scripts/go_module.py darwin-arm64 build/go-archives build/go-module/darwin-arm64
go work init ./go ./build/go-module/darwin-arm64
(cd go && go test ./...)
```

原生代码改动后，重新执行前两条构建和打包命令。已有工作区可用 `go work use` 加入这两个模块。

## 文档

- [docs/guide.zh-CN.md](docs/guide.zh-CN.md)：使用指南，涵盖数据模型、写入、查询、SQL 表、保留期、持久性和运维。
- [include/pulseten.h](include/pulseten.h)：完整的 C API 参考，涵盖持久性、恢复、锁和内存限制。
- [go/](go)：Go 包，在该目录下用 `go doc -all` 查看完整接口。
- [docs/benchmark.md](docs/benchmark.md)：测试方法和完整结果。
- [CHANGELOG.md](CHANGELOG.md)：每个版本的变更。

## 许可证

[Apache License 2.0](LICENSE)
