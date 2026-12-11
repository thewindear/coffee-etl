# Design

## Context

Change #1 与 Change #2 已完成异步管道调度、`ByteSemaphore` 背压、`BasePipeline` 与 `FieldContext` 清洗体系。Change #3（`sql-batch-sink`）在 `src/coffee_etl/adapters/sinks/` 下实现生产级关系型数据库批写适配器 `SqlBatchSink`，严格仅依赖 `core` 协议与契约，不反向依赖 `runtime` 或 `extract`/`transform`。

## Goals / Non-Goals

**Goals:**
- 使用 SQLAlchemy 2.0 Async Core（非 ORM）实现高吞吐批量写入，同时支持 PostgreSQL（`asyncpg`）、MySQL（`asyncmy`）与测试用 SQLite（`aiosqlite`）。
- 实现 4 种 `WriteMode` 方言生成、`version_field` 条件更新、`merge_by_select` 先查后拆、启动期反射校验、微批二分毒丸隔离及下游故障熔断器。
- 在无外部 PG/MySQL 服务的前提下，通过 `aiosqlite` 真实异步数据库执行 + PG/MySQL 方言 SQL 编译文本断言，保证 CI 100% 覆盖核心逻辑。

**Non-Goals:**
- 不自动执行建表/改表 DDL。
- 不实现跨多张不同表的分布式事务（各表微批按 `Engine` 既有机制独立落库与引用计数 Ack）。

## Decisions

### 1. 模块布局与依赖配置

```text
src/coffee_etl/adapters/sinks/
├── __init__.py
├── config.py           # TableWriteConfig & resolve_table_write_config(model)
├── circuit_breaker.py  # CircuitBreaker (CLOSED -> OPEN -> HALF_OPEN)
├── dialects.py         # PG / MySQL / SQLite UPSERT、INSERT IGNORE 与版本条件 SQL 构建
└── sql_batch.py        # SqlBatchSink（实现 core.protocols.Sink）
```

- `pyproject.toml` 新增可选扩展：`pg = ["sqlalchemy[asyncio]>=2.0", "asyncpg>=0.29"]`、`mysql = ["sqlalchemy[asyncio]>=2.0", "asyncmy>=0.2.9"]`、`sql = ["sqlalchemy[asyncio]>=2.0", "asyncpg>=0.29", "asyncmy>=0.2.9"]`；并在 `[dependency-groups].dev` 加入 `"sqlalchemy[asyncio]>=2.0"` 与 `"aiosqlite>=0.20"`。

### 2. 表级写入元数据与 `merge_by_select` 流程

- `TableModel` 支持可选类属性（或通过 `SqlBatchSink(table_configs={...})` 显式传入覆盖）：
  - `__write_mode__: ClassVar[WriteMode]`（默认 `WriteMode.INSERT`）
  - `__conflict_keys__: ClassVar[tuple[str, ...]]`
  - `__version_field__: ClassVar[str | None]`
  - `__update_fields__: ClassVar[tuple[str, ...] | None]`
- **`merge_by_select` 执行流**（彻底避免 `ON DUPLICATE KEY UPDATE` / `ON CONFLICT` 预分配自增 ID 导致空洞暴增）：
  1. 若批次内存在重复 `conflict_keys`，先在内存按后者覆盖前者（或按 `version_field` 取较大者）做批内去重；
  2. 执行一次批量 `SELECT <conflict_keys>[, <version_field>] FROM <table> WHERE <tuple_(conflict_keys).in_(keys)>`；
  3. 拆分为 `to_insert`（库中不存在）与 `to_update`（库中存在且满足 `new_version >= db_version`）；
  4. `to_insert` 走批量 `INSERT`，`to_update` 走批量参数化 `UPDATE`（仅更新非冲突列或 `__update_fields__`）。

### 3. 异常分类、微批二分隔离（Batch Bisect）与熔断器

- **异常分类**：
  - 数据库连接断开、超时、死锁（如 MySQL `1213` / PG `40001` / `OperationalError` / `TimeoutError`）归类为 `TransientError`，计入 `CircuitBreaker` 失败计数并触发 `Engine` 指数退避重试；
  - 数据约束/类型错误（`IntegrityError`、`DataError`、`StatementError` 等）归类为 `PermanentError`，**不触发熔断器**，而是进入 **Batch Bisect**：
    - 若当前切片 `len(rows) > 1`，拆分为 `rows[:mid]` 与 `rows[mid:]` 各自在独立事务中递归写入；
    - 正常切片直接提交落库；当切片缩小至 `len(rows) == 1` 仍失败时，收集该单条坏记录；
    - 若整批存在坏记录，好记录已安全落库，最后抛出汇总的 `PermanentError`（携带 `failed_rows` 索引/详情），由 `Engine` 交由 `ErrorSink` 隔离。
    - *(注：为配合 `Engine` 按行精度隔离，Change #3 将在 `SqlBatchSink` 提供可配置的 `on_row_error` 回调或与 `Engine` 协同只把失败记录送入 `ErrorSink` 而不错杀同批好行。)*

### 4. `CircuitBreaker` 状态机

- `CLOSED`：正常放行；连续瞬时失败达到 `failure_threshold`（默认 5）转入 `OPEN`。
- `OPEN`：在 `recovery_timeout_sec`（默认 30s）内直接抛出 `TransientError(code="CIRCUIT_OPEN")`（避免雪崩）；超时后转入 `HALF_OPEN`。
- `HALF_OPEN`：仅放行 1 个并发探测请求；成功则重置计数转回 `CLOSED`，失败则立即退回 `OPEN`。

## Risks / Trade-offs

- **[Risk] 单条毒丸导致整批抛出 `PermanentError` 时，若 `Engine` 将整批所有 `EnvelopeTracker` 都送入 `ErrorSink` 会冤杀同批好行** → **Mitigation**: 当 `SqlBatchSink` 启用 `bisect_on_error=True` 且部分好行已落库时，只将真正失败的坏行通过结构化异常/行级结果回调反馈给 `Engine`，好行对应的 `EnvelopeTracker` 正常推进 `ack()`。
- **[Risk] `merge_by_select` 在高并发多 Worker 同时写同一 `conflict_key` 时存在极小概率并发 `INSERT` 竞态冲突** → **Mitigation**: 若 `to_insert` 遇到唯一键冲突，自动退避重查或提示用户高并发写同一主键场景改用 `upsert`。
