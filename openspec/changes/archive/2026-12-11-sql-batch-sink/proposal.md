# Proposal

## Why

前两个里程碑已经打通了异步调度引擎、双模式文档解析与 `FieldContext` 清洗管道，但目前持久化端仅具备内存测试替身 `MemorySink`。为了在日均千万级吞吐下把清洗后的多表数据安全、幂等地写入生产关系型数据库，并避免高频 `UPSERT` 导致的自增 ID 暴增、乱序旧写新、单条毒丸拖垮整批写入以及下游宕机雪崩，需要引入基于 SQLAlchemy 2.0 Async Core 的高吞吐持久化适配器 `SqlBatchSink`。

## What Changes

- 新增数据库写入元数据配置能力（`TableWriteConfig` 及 `TableModel` 可选类属性 `__write_mode__`、`__conflict_keys__`、`__version_field__`、`__update_fields__`），统一在模型或 Sink 配置中声明写入契约。
- 基于 SQLAlchemy 2.0 Async Core 实现 `SqlBatchSink`（支持 PostgreSQL `asyncpg` 与 MySQL `asyncmy` 可选 extras），原生支持 4 种 `WriteMode`：
  - `insert`（纯追加）
  - `upsert`（PG `ON CONFLICT DO UPDATE` / MySQL `ON DUPLICATE KEY UPDATE`）
  - `insert_ignore`（冲突跳过）
  - `merge_by_select`（批次内先批量 `SELECT` 查重，再拆分为新增 `INSERT` 与变更 `UPDATE`，彻底避免自增主键空洞暴增）
- 支持 `version_field` 乱序防旧覆盖新（仅当新记录版本号 `>=` 库中版本号时才执行更新）。
- 实现启动期只读表结构校验（反射检查目标表与列是否存在，**严禁自动创建或修改 DDL**）。
- 实现微批二分毒丸隔离（Batch Bisect）：当批量写入遇到数据类永久异常（如字段超长、类型溢出、外键/唯一约束冲突）时自动二分降级精准隔离单条坏记录，保护同批正常数据顺利落库。
- 实现下游数据库故障熔断器（`CircuitBreaker`）：连续连接/瞬时故障达到阈值自动跳闸暂停写入并抛出 `TransientError`/`CircuitOpenError`，冷却后进入半开探测恢复。

### Non-goals（本变更明确不做）

- 不自动创建或迁移数据库表结构（不集成 Alembic 或自动 DDL）。
- 不包含 Kafka / Redis / HTTP / OSS 外部源与远端 `PayloadResolver`（归属 Change #4 `sources-and-resolvers`）。
- 不包含 `structlog` 生产配置、`PipelineStats` 日汇总、`CoffeeApp` 与 CLI 启动器（归属 Change #5 `observability-and-cli`）。

## Capabilities

### New Capabilities
- `sql-batch-sink`: 提供基于 SQLAlchemy 2.0 Async Core 的 MySQL/PostgreSQL 微批持久化适配器，涵盖 4 种写入模式（含 `merge_by_select`）、`version_field` 防旧覆盖新、启动期表结构校验、微批二分毒丸隔离及下游故障熔断器。

### Modified Capabilities
<!-- 不修改既有的 core-contracts、async-runtime、dual-mode-extract 与 transform-context 规范 -->

## Impact

- 更新 `pyproject.toml`：新增可选扩展 `[pg]`（`sqlalchemy[asyncio]>=2.0`、`asyncpg`）、`[mysql]`（`sqlalchemy[asyncio]>=2.0`、`asyncmy`）与 `[sql]`，并在 `dev` 组加入 `sqlalchemy[asyncio]>=2.0` 与 `aiosqlite>=0.20` 用于无外部数据库服务的全自动集成测试。
- 新增 `src/coffee_etl/adapters/sinks/` 模块，严格仅依赖 `core` 契约与协议。
