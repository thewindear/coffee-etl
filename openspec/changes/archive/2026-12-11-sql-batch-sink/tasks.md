# Tasks

## 1. 异步数据库依赖与目录配置

- [x] 1.1 更新 `pyproject.toml` 新增可选扩展 `[pg]`、`[mysql]`、`[sql]`，并在 `dev` 组安装 `sqlalchemy[asyncio]>=2.0` 与 `aiosqlite>=0.20`；创建 `src/coffee_etl/adapters/{__init__,sinks/__init__}.py` 与 `tests/adapters/sinks/__init__.py`，运行 `uv sync` 验证依赖安装成功。

## 2. 表写入配置、熔断器与方言 SQL 构建

- [x] 2.1 在 `src/coffee_etl/core/contracts.py` 为 `TableModel` 增加可选写入元数据类属性（`__write_mode__`、`__conflict_keys__`、`__version_field__`、`__update_fields__`），实现 `src/coffee_etl/adapters/sinks/config.py`（`TableWriteConfig` 与 `resolve_table_write_config`）及 `src/coffee_etl/adapters/sinks/circuit_breaker.py`（`CircuitBreaker` 三态状态机），编写 `tests/adapters/sinks/test_config_and_breaker.py` 验证通过。
- [x] 2.2 实现 `src/coffee_etl/adapters/sinks/dialects.py`（构建 PostgreSQL `ON CONFLICT`、MySQL `ON DUPLICATE KEY UPDATE`、SQLite `ON CONFLICT` 与 `INSERT IGNORE` 及 `version_field` 条件更新语句），并编写 `tests/adapters/sinks/test_dialects.py` 通过方言编译断言 PG 与 MySQL 生成的 SQL 与绑定参数完全符合预期。

## 3. SqlBatchSink 核心实现与生产护栏

- [x] 3.1 实现 `src/coffee_etl/adapters/sinks/sql_batch.py`（基于 SQLAlchemy 2.0 Async Core 实现 `Sink` 协议，支持 `insert` / `upsert` / `insert_ignore` / `merge_by_select`、`version_field` 防旧覆盖新、启动期只读表结构校验 `validate_schemas()`、微批二分毒丸隔离 Batch Bisect 与 `CircuitBreaker` 异常分类联动），在 `tests/adapters/sinks/test_sql_batch_sink.py` 中基于 `aiosqlite` 内存库验证全部 4 种写入模式、防旧覆盖新、缺表缺列校验报错、50 条含 1 条毒丸二分隔离及熔断跳闸恢复。
- [x] 3.2 完善 `Engine` 与 `SqlBatchSink` 行级毒丸隔离联动（当批写部分好行已落库、仅部分坏行失败时，好行正常推进 `ack()`，仅坏行进 `ErrorSink`），编写 `tests/integration/test_e2e_sql_batch_pipeline.py`（`BasePipeline` -> `Engine` -> `SqlBatchSink(aiosqlite)` 完整多表 Fan-out + 毒丸隔离端到端测试），运行 `uv run pytest`、`uv run ruff check .` 与 `uv run pyright` 验证全部通过且零告警。

## Workflow follow-up

- 本变更全部任务完成后，运行 `openspec verify sql-batch-sink` 并执行 `openspec archive sql-batch-sink` 将 `sql-batch-sink` 归档至主 specs，随后再开启 Change #4 `sources-and-resolvers`。
