# PulseTen 使用指南

[English](guide.md) | 简体中文

本指南介绍如何在 C 和 Go 中使用 PulseTen：数据模型、写入与查询、SQL 表、保留期、持久性以及运维。每个函数和选项的细节见 API 参考：C 是 [include/pulseten.h](../include/pulseten.h)，Go 是 [go/](../go) 目录下的 `go doc -all`。

- [概念](#概念)
- [打开与关闭](#打开与关闭)
- [写入数据点](#写入数据点)
- [管理时序表](#管理时序表)
- [查询](#查询)
- [SQL 表](#sql-表)
- [分区与保留期](#分区与保留期)
- [持久性与恢复](#持久性与恢复)
- [内存与线程](#内存与线程)
- [并发](#并发)
- [错误](#错误)
- [监控](#监控)
- [备份与升级](#备份与升级)
- [删除数据库](#删除数据库)
- [限制](#限制)

## 概念

**数据库。** 一个数据库就是一个目录，同一时间只能被一个进程打开；在同一进程或其他进程中再次打开会返回 `LOCKED`。库运行在你的进程内，没有服务端。

**时序表。** 指标、事件等带时间戳的数据写入时序表，通过原生写入 API 写入。每一行称为一个*数据点*（point），包含：

| 列 | 类别 | 类型 | 说明 |
| --- | --- | --- | --- |
| `time` | 时间 | `TIMESTAMP` | 自 1970-01-01 UTC 起的微秒数，不能为 NULL。 |
| tag | 标签 | `VARCHAR` | 标识序列，例如 `host`、`region`。 |
| field | 字段 | `BOOLEAN`、`BIGINT`、`DOUBLE` 或 `VARCHAR` | 测量值，每个数据点至少一个。 |

表的列由写入本身定义：第一次被接受的写入创建表和列，之后的写入可以增加列。列的类别和类型一旦确定就不会改变。数据点没有提供的列为 NULL。

**SQL 表。** 主机、设备、用户等维度数据存放在普通的 DuckDB 表中，用 SQL 创建和修改，支持标准的 DuckDB SQL，包括事务、约束和索引，少数限制见 [SQL 表](#sql-表)。

**查询。** 查询是一条 DuckDB `SELECT`，可以同时读取时序表和 SQL 表，也可以把两者关联起来。每条查询在打开时固定一个一致性快照，包含快照固定前完成的写入，包括仍在内存中的写入。

**写入如何存储。** 一次写入会追加到预写日志（WAL）和内存中的列式缓冲区 *memtable*，调用返回后即可被查询到。后台线程把 memtable 按时间分区批量落盘到 DuckDB，然后删除不再需要的 WAL 文件。

## 打开与关闭

用默认设置打开数据库；目录不存在时会自动创建，但父目录必须存在。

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

需要修改设置时，从默认值开始，只改需要的项：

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

| C 字段 | Go 字段 | 默认值 | 含义 |
| --- | --- | --- | --- |
| `m_create_if_missing` | `CreateIfMissing` | 开 | 目录中没有数据库时创建。 |
| `m_flush_interval_ms` | `FlushInterval` | 1 s | 待落盘写入的最长等待时间，也是后台维护间隔和刷盘内存不足后的重试间隔。 |
| `m_write_lock_timeout_ms` | `WriteLockTimeout` | 0（一直等） | 写入、建表、修改和删表时每次等待表锁的上限。 |
| `m_memtable_limit_bytes` | `MemtableLimitBytes` | 128 MiB | 内存中未落盘数据达到该值时，写入等待；0 表示从不等待。 |
| `m_memtable_flush_percent` | `MemtableFlushPercent` | 50 | 待落盘列数据达到 memtable 上限的这一百分比时触发刷盘，取值 1–100。容量上限为 0 时关闭字节触发条件。 |
| `m_wal_file_size_bytes` | `WALFileSizeBytes` | 128 MiB | WAL 达到该大小时切换到新文件。 |
| `m_partition_duration_hours` | `PartitionDurationHours` | 24 | 每个时间分区的小时数，创建数据库时确定。 |
| `m_retention_hours` | `RetentionHours` | 0（全部保留） | 没有单独设置的表使用的默认保留期。 |
| `m_max_future_skew_seconds` | `MaxFutureSkew` | 0（关闭） | 拒绝超过这么远的未来时间点。 |
| `m_wal_sync` | `WALSync` | 关 | 写入返回前同步 WAL，见[持久性](#持久性与恢复)。 |
| `m_duckdb_memory_limit_bytes` | `DuckDBMemoryLimitBytes` | DuckDB 默认 | DuckDB 的缓冲内存预算。 |
| `m_duckdb_threads` | `DuckDBThreads` | DuckDB 默认 | DuckDB 执行线程数。 |

除分区时长外，所有设置只对本次打开有效。

关闭时：

- C 中要先销毁所有查询结果，并确保没有其他线程正在调用这个数据库：`pulseten_close()` 会立即释放句柄。
- Go 中 `Close` 会关闭仍打开的 `Rows`，并等待正在执行的调用。如果不想等待，先取消它们的 context。

关闭不会把 memtable 落盘。未落盘的写入保留在 WAL 中，下次打开时重放。关闭也不会 sync WAL：`WALSync` 关闭时，关闭后立即断电仍可能丢失最近的写入。

## 写入数据点

一次写入把一批数据点写入一张表。整批要么全部接受，要么全部拒绝；成功后已写入 WAL，并对新查询可见。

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
    .m_time_us = (int64_t)time(NULL) * 1000000, /* 当前时间，单位微秒 */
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
	// 更多数据点 ...
)
```

Go 中字段的类型由 Go 值决定：`bool` 是 `BOOLEAN`，整数是 `BIGINT`，`float32` 和 `float64` 是 `DOUBLE`，`string` 是 `VARCHAR`。无符号整数的值必须能放进有符号 64 位整数。时间精确到微秒。

各行的字段名相同且类型都是 `DOUBLE` 时，可以用 `WriteFloat64` 直接传入 Unix 微秒时间戳和按行排列的数值。如需写入标签，可在 `Tags` 中为每行传入一个标签切片。

```go
now := time.Now().UnixMicro()
err := db.WriteFloat64("cpu", pulseten.Float64Batch{
	FieldNames: []string{"usage", "idle"},
	TimeMicros: []int64{now, now + 1},
	Values:     []float64{12.5, 87.5, 17.0, 83.0},
})
```

**尽量批量写入。** 每次调用都有固定开销，吞吐来自大批量：每次几百到几千个数据点。一批最多 65,536 个数据点、约 8 MiB 数据，且数据点最多落在 32 个不同的 UTC 日期上。一批内的数据点不需要按时间排序，不同调用也可以写入任意时间。

**表结构规则。**

- 表名和列名是 ASCII 标识符，不区分大小写，以小写存储。以 `_pt_` 开头的名字保留，列名 `time` 也是保留名。表名还不能以 `duckdb_`、`sqlite_`、`pragma_` 或 `pg_` 开头，这些前缀留给 DuckDB 自己的对象。
- 新的标签名或字段名会增加一列，之前的行读出来为 NULL。
- 写入的类别或类型与已有列不同时返回 `SCHEMA_CONFLICT`。例如 `cores` 创建时是 `BIGINT`，之后写成 `DOUBLE`；或 `host` 原本是标签，之后写成字段，都是冲突。
- 一张表最多 64 列，包括 `time`，所以一个数据点的标签和字段合计最多 63 个。
- `DOUBLE` 字段值必须是有限数。

**不去重。** 每个被接受的数据点都是新的一行。同样的时间和标签写两次会存两行；需要去重时在查询中处理。

**时间戳。** 时间是 UTC，必须在 [1900-01-01, 2200-01-01) 范围内。设置了保留期时，一批中有数据点早于截止时间时，这批写入会被拒绝，返回 `INVALID_ARGUMENT`。设置了 `MaxFutureSkew` 时，含有过远未来时间点的一批也会以同样方式被拒绝。

**标签没有索引。** PulseTen 不为标签建索引。只按标签过滤的查询会读取时间范围内的所有分区，所以请同时按 `time` 过滤。

**被拒绝的写入。** 除 `OUTCOME_UNKNOWN` 外，所有错误都表示什么也没写入。接下来怎么做取决于错误：

- `INVALID_ARGUMENT`、`SCHEMA_CONFLICT` 和 `LIMIT_EXCEEDED`：修正这批数据后重新写入。
- `LOCK_TIMEOUT` 和 `OUT_OF_MEMORY`：原样重试。
- `IO_ERROR` 和 `FENCED`：先关闭并重新打开数据库，见[错误](#错误)。
- `OUTCOME_UNKNOWN`：这批数据可能已存储，也可能没有。重新打开并检查后再决定是否重写。

## 管理时序表

写入会在需要时自动建表，所以声明表是可选的。表需要单独的分区时长或保留期，或者需要在数据到来之前就存在时，再声明它：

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

声明的表在第一次写入之前没有列；在此之前查询它会返回 `TABLE_NOT_INITIALIZED`。

之后可以用 `pulseten_set_table_options()` / `SetTableOptions` 修改表的保留期。表的分区时长不能修改。

| 保留期设置 | C | Go |
| --- | --- | --- |
| 使用打开时的数据库默认值 | `PULSETEN_USE_DEFAULT_RETENTION` | `nil` |
| 全部保留 | `0` | 指向 `0` 的指针 |
| 保留 N 小时 | `N` | 指向 `N` 的指针 |

用 `pulseten_drop_table()` / `DropTable` 删除一张表及其全部数据。删表会等待这张表上打开的结果，见[并发](#并发)。删表前会先把 memtable 落盘，所以耗时取决于缓冲的数据量。删除后这个名字可以重新使用，列也重新定义。

用 `pulseten_catalog_snapshot()` / `Tables` 列出时序表及其列和设置。结果包括尚无列的已声明表，以及未落盘写入新增的列；不包括 SQL 表。

## 查询

查询是 DuckDB `SELECT` 语句。时序表用不带限定的名字引用，或写成 `main.<name>`。

C 中按块读取结果，每块最多 2,048 行：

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

Go 的 `Rows` 逐行读取结果：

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

**按时间过滤。** 数据按时间分区存储，`time` 上的条件可以让查询跳过范围之外的分区。让 `time` 直接与常量比较：时间戳参数、`TIMESTAMP '2026-01-01'` 或 `DATE '2026-01-01'` 字面量，或者 `'2026-01-01 00:30:00'` 这样的字符串。对 `time` 套用函数或做运算，或者与 `now() - INTERVAL 1 HOUR` 这类表达式比较，可能读取所有分区；这时请把算好的时间作为参数传入。这些字面量和 `Rows.Time` 返回的值都是 UTC 时间。可以用 `pulseten_explain()` / `Explain` 查看执行计划。

**快照。** 查询在打开时固定一个一致性快照：从调用开始到快照固定之间完成的写入可能包含在结果中，快照固定之后的写入不可见，即使在读取结果期间也是如此。打开成功后结果保持稳定。结果在销毁或关闭之前一直持有它的快照和表锁。结果要尽快释放：部分写入和表变更会等待它们，见[并发](#并发)。

**参数。** 用 `$1`、`$2`……或 `?` 传值，不要把值拼进 SQL。参数只能代表值，不能代表表名或列名。Go 中用 `nil` 表示 NULL，`time.Time` 表示 `TIMESTAMP`，也可以传 bool、整数、浮点数或字符串。

**结果类型。** 值按 `BOOLEAN`、`BIGINT`、`DOUBLE`、`TIMESTAMP` 或 `VARCHAR` 读取。其他 DuckDB 类型请在查询中转换，例如 `CAST(x AS DOUBLE)` 或 `CAST(x AS VARCHAR)`；结果中有不支持类型的列时，查询返回 `INVALID_ARGUMENT`。

**停止查询。** Go 中使用 `QueryContext` 并取消 context，或从另一个 goroutine 调用 `Rows.Interrupt`。C 中用传给 `pulseten_query_with_params()` 的 `pulseten_cancel_t` 句柄取消打开阶段，用另一个线程调用 `pulseten_result_interrupt()` 停止正在执行的查询。

**查询的限制。** 查询只能是一条 `SELECT`。CTE、子查询和关联都可以；表函数（例如 `read_csv()`）会被拒绝。其他语句请用 `pulseten_exec()` / `Exec`。

## SQL 表

用 `pulseten_exec()` / `Exec` 创建、修改 SQL 表，它直接在 DuckDB 中执行 SQL 并丢弃结果行。通过查询读取 SQL 表，或把它与时序数据关联。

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

`exec` 的规则：

- 每次调用使用一个新的 DuckDB 连接。事务必须在一次调用内开始并结束：`BEGIN; ...; COMMIT;`。调用返回时未结束的事务会回滚，会话设置和临时对象也不会带到下一次调用。
- 一次调用可以包含多条语句。某条语句失败时，事务之外的前面语句可能已经提交。
- 带参数时只能是一条 `SELECT`、`INSERT`、`UPDATE`、`DELETE` 或 `MERGE` 语句。
- SQL 不能创建、修改或删除时序表，也不能访问 PulseTen 内部的 `_pt_` 对象。时序表只能通过上面的 API 管理。
- 设置 `fsync_mode` 会被拒绝，它由 `m_wal_sync` 控制。DuckDB 的全局设置（例如 `SET memory_limit`）对整个数据库生效。
- 导入数据库，或把整个数据库复制到 PulseTen 的存储中，会被拒绝。
- 需要可中断的调用时，使用带取消句柄的 `pulseten_exec_with_params()`，或 `ExecContext`。

SQL 表不分区，也不受保留期影响。调用返回时它们的提交已经持久化，见[持久性](#持久性与恢复)。

## 分区与保留期

时序数据存放在按时间划分的分区中，分区边界对齐到自 1970-01-01 UTC 起的整小时，默认每个分区 24 小时。分区时长在创建数据库或表时确定，之后不能改变。分区越长，DuckDB 对象越少越大；分区越短，时间过滤能跳过的数据越精细，保留期也能更早释放空间。

保留期维护一个最近数据的滑动窗口：

- 早于截止时间的写入会被拒绝。
- 查询立即排除更早的行，截止时间在查询开始时确定。
- 后台线程在分区的整个时间范围都早于截止时间后，整块删除该分区，最多比截止时间晚一个分区时长加一轮后台处理。删除后的空间留给新数据复用，数据库文件不一定会变小。

延长一张表的保留期可能让仍在磁盘上的行重新可见；已删除分区中的行无法恢复。

## 持久性与恢复

| 事件 | 默认（`WALSync` 关） | `WALSync` 开 |
| --- | --- | --- |
| 进程崩溃 | 已确认的写入不会丢失。 | 已确认的写入不会丢失。 |
| 操作系统崩溃或断电 | 最近已确认的写入可能丢失。 | 已确认的写入不会丢失。 |
| 写入延迟 | 写入操作系统页缓存后返回。 | 等待同步；并发写入共享一次同步。 |

默认情况下，写入在操作系统回写或后台落盘时到达磁盘，以先发生者为准：每次落盘都会先同步 WAL。memtable 中所有表和分区合计累积 204,800 行待落盘数据、待落盘列数据达到 memtable 上限的指定比例（默认 50%），或最早一笔待落盘写入等待满刷盘间隔（默认 1 秒），都会触发后台刷盘。调度和 I/O 会影响完成时间。SQL 表的提交在两种设置下都会同步，但在 macOS 上不会穿透磁盘自身的缓存。

打开时，PulseTen 把 WAL 重放到 memtable。序号晚于已落盘位置的记录需要重放，会校验完整载荷；已经落盘的记录只校验记录框架，载荷不再读取，所以打开成功不能证明这些载荷完好。在最新的 WAL 文件中，恢复会停在第一条损坏或不完整的记录处（例如断电之后），并丢弃文件中其后的全部内容，包括后面完好的记录；这种损坏不会作为错误报告。较旧的 WAL 文件中出现损坏，或者 WAL 没有覆盖已落盘的数据，会让打开失败并返回 `CORRUPTION`。

一个 WAL 文件中的写入全部落盘到 DuckDB 后，该文件会被删除。所有写入都已落盘时（例如数据库空闲时），只保留一个仅含文件头的 WAL 文件。

## 内存与线程

PulseTen 的内存主要有两部分：

- **Memtable。** 未落盘的写入，上限为 `m_memtable_limit_bytes`（默认 128 MiB）。memtable 满时，等待空间的写线程会唤醒后台线程，即使已发布的数据量低于刷盘阈值，也会把这些数据刷盘。`m_throttled_writes` / `ThrottledWrites` 统计等待过的写入。
- **DuckDB。** 查询执行、存储缓冲和落盘使用 DuckDB 的缓冲管理器，上限为 `m_duckdb_memory_limit_bytes`。默认值是 DuckDB 自己的默认，即物理内存的一定比例。进程需要控制在某个预算内时，请显式设置。

`m_duckdb_threads` 设置 DuckDB 执行查询和落盘的线程数。PulseTen 自身只增加一个后台线程。

## 并发

- 一个数据库句柄可以被任意多个线程或 goroutine 同时使用。不同线程的写入会合并成组，一起提交到 WAL。
- C 中 `pulseten_close()` 不能与同一句柄上的其他调用重叠。
- 一个查询结果同一时间只能由一个线程读取；只有中断调用可以来自其他线程。
- 查询不阻塞普通写入。新增列的写入，以及修改或删除表，会等待这张表上打开的结果，之后这张表上的查询和写入会排在它们后面。`m_write_lock_timeout_ms` / `WriteLockTimeout` 限制这些等待；超时时调用返回 `LOCK_TIMEOUT`，什么也不改变。

## 错误

C 中每个返回 `pulseten_status_t` 的函数都会设置一条线程级的消息，用 `pulseten_error_message()` 读取。Go 中错误是 `*pulseten.Error`，包含 `Code` 和消息；用 `errors.Is(err, pulseten.ErrSchemaConflict)` 等方式比较。

| 状态 | 含义 | 处理 |
| --- | --- | --- |
| `INVALID_ARGUMENT` | 输入错误、表不存在或语句被拒绝。什么也没改变。 | 修正输入。 |
| `SCHEMA_CONFLICT` | 写入给列指定了另一种类别或类型。什么也没写入。 | 修正输入。 |
| `LIMIT_EXCEEDED` | 超出了大小或数量限制。 | 拆分批次或缩短值。 |
| `LOCK_TIMEOUT` | 等待表锁超时。什么也没改变。 | 重试。 |
| `TABLE_NOT_INITIALIZED` | 声明的表还没有列。 | 先写入数据。 |
| `INTERRUPTED` | 查询或调用被取消。 | — |
| `LOCKED` | 另一个句柄或进程已打开这个数据库。 | 先关闭它。 |
| `ERROR` | SQL 错误，或没有更具体代码的失败。 | 查看消息。 |
| `OUT_OF_MEMORY` | 内存分配失败。 | 稍后重试或降低内存使用。 |
| `IO_ERROR` | 操作系统 I/O 调用失败。 | 检查磁盘；写入失败后重新打开。 |
| `CORRUPTION` | 存储的数据未通过校验。 | 保留目录以便排查；从[备份](#备份与升级)恢复。 |
| `FENCED` | 之前的失败已让数据库停止服务（fenced）。 | 关闭后重新打开。 |
| `OUTCOME_UNKNOWN` | 操作可能生效也可能没有。 | 重新打开并检查后再重试。 |

当某次失败让数据库状态不确定时（例如 WAL 写入失败），数据库会进入 *fenced* 状态，停止服务。之后的所有调用，包括查询和写入，都返回 `FENCED`；关闭句柄并重新打开，打开时会从 WAL 恢复。

## 监控

`pulseten_stats()` / `Stats` 返回一组计数器，其中包括：

| 计数器 | 含义 |
| --- | --- |
| `m_visible_seq`、`m_flushed_seq` | 最新可见写入和最新落盘写入的序号。两者之差是只存在于 memtable 和 WAL 中的部分。 |
| `m_memtable_bytes` | 内存中未落盘的数据量。 |
| `m_wal_file_count` | 磁盘上的 WAL 文件数。 |
| `m_background_flushes`、`m_background_errors` | 存储了数据的后台落盘次数，以及失败的后台轮次。 |
| `m_throttled_writes` | 等待过 memtable 空间的写入数。 |
| `m_expired_partitions` | 因保留期删除的分区数。 |

`m_background_errors` 增长时，用 `pulseten_copy_background_error()` / `BackgroundError` 读取最近一次失败。失败的落盘会在下一轮重试，期间写入仍安全地保存在 WAL 中；但如果这次失败让数据库进入了 fenced 状态，需要重新打开。

## 备份与升级

备份数据库时，先关闭它，再复制整个目录，包括 WAL 文件。复制出来的目录可以像原目录一样打开。目前没有在线备份：不要在数据库打开时复制目录。

在首个正式版本 0.1.0 之前，每个 0.1.0-rc.N 候选版本都可能改变 API 或磁盘格式；升级前请阅读 [CHANGELOG](../CHANGELOG.md)，并为无法重建的数据库保留备份。

## 删除数据库

`pulseten_drop_database()` / `DropDatabase` 删除一个已关闭的数据库目录：数据、WAL 和溢出文件。目录中有未知文件或链接时会拒绝删除，因此不会误删无关数据。删除前先关闭所有句柄。

## 限制

| 限制 | 值 |
| --- | --- |
| 每次写入的数据点数 | 65,536 |
| 每次写入的数据量 | 约 8 MiB |
| 每次写入涉及的 UTC 日期数 | 32 |
| 每张表的列数（包括 `time`） | 64 |
| 表名或列名 | 128 字节 |
| 标签或字段字符串 | 1 MiB |
| 时间戳 | [1900-01-01, 2200-01-01) UTC，微秒精度 |
| 分区时长 | 1 到 8,784 小时 |
| 保留期 | 最多 2,640,000 小时 |
| C 结果每块行数 | 2,048 |
