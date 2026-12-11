# Tasks

## 1. 依赖与包结构配置

- [x] 1.1 更新 `pyproject.toml` 新增核心依赖 `structlog>=24.0` 与可选 `[worker]` extra `typer>=0.12`，在 `[project.scripts]` 中注册 `coffee-etl = "coffee_etl.worker.cli:main"`；创建 `src/coffee_etl/observability/__init__.py`、`src/coffee_etl/adapters/audit/__init__.py`、`tests/observability/__init__.py` 与 `tests/adapters/audit/__init__.py`，运行 `uv sync` 并通过 `uv run coffee-etl --help` 验证 CLI 入口注册成功。

## 2. 双通道日志、脱敏与 PipelineStats

- [x] 2.1 实现 `src/coffee_etl/observability/redaction.py`（`RedactionConfig`、敏感键遮蔽、DSN 凭据遮蔽、手机号/邮箱/身份证号及自定义正则 PII 脱敏与 `redact_audit_event()`）和 `src/coffee_etl/observability/logging.py`（`configure_logging()`、`get_system_logger()`、`get_audit_logger()`，`log_type="system"` vs `log_type="audit"` 双分流及脱敏处理器），并编写 `tests/observability/test_logging_and_redaction.py` 验证通过。
- [x] 2.2 实现 `src/coffee_etl/observability/stats.py`（`SuccessLogMode`、`DailyPipelineStats`、`PipelineStats` 按 `(pipeline, event_date)` 聚合 `fetched`/`clean_success`/`degraded_success`/`filtered`/`failed` 与分表写入行数及 `snapshot()` 导出），在 `src/coffee_etl/observability/__init__.py` 导出公共符号，并编写 `tests/observability/test_stats.py` 验证多流水线跨日隔离与快照不可变性。

## 3. 三档可插拔 AuditSink 持久化适配器

- [x] 3.1 实现 `src/coffee_etl/adapters/audit/structlog_sink.py`（`StructlogAuditSink` 脱敏并输出 `log_type="audit"`）与 `src/coffee_etl/adapters/audit/local_jsonl.py`（`LocalJsonlAuditSink` 按天滚动写入 `.jsonl` 与查询辅助方法），并编写 `tests/adapters/audit/test_structlog_and_jsonl_sinks.py` 验证脱敏输出与按天滚动落盘。
- [x] 3.2 实现 `src/coffee_etl/adapters/audit/local_sqlite.py`（`LocalSqliteAuditSink` 基于标准库 `sqlite3` + `asyncio.to_thread` + WAL 模式、索引建表、微批提交与 `query()`/`stats()` 多维检索），并编写 `tests/adapters/audit/test_local_sqlite_sink.py` 验证并发写入与多维检索结果。
- [x] 3.3 实现 `src/coffee_etl/adapters/audit/db_guarded.py`（`DbGuardedAuditSink` 基于 SQLAlchemy Async Core，含采样率、令牌桶限流、微批写入与 `purge_expired()` TTL 清理），在 `src/coffee_etl/adapters/audit/__init__.py` 与 `src/coffee_etl/adapters/__init__.py` 导出新增类，并编写 `tests/adapters/audit/test_db_guarded_sink.py`（基于 `aiosqlite`）验证限流、采样、微批与 TTL 清理。

## 4. Engine 可观测性集成

- [x] 4.1 扩展 `src/coffee_etl/worker/engine.py`：支持注入共享 `byte_semaphore` 与 `stats: PipelineStats`，在 `EngineConfig` 新增 `success_log_mode` 与 `success_sample_rate`，在 5 阶段执行与 Fan-out 结算点区分 `clean_success` 与 `degraded_success`、`filtered`、`failed` 并记录系统生命周期日志，编写 `tests/worker/test_engine_observability.py` 验证 Fan-out 一次性结算、共享预算与 `SuccessLogMode`。

## 5. CoffeeApp 多源容器、HTTP 探针与 CLI

- [x] 5.1 实现 `src/coffee_etl/worker/health.py`（`ProbeServer` 基于 `asyncio.start_server` 暴露 `/healthz`、`/readyz` 与 Prometheus 文本格式 `/metrics`）与 `src/coffee_etl/worker/app.py`（`CoffeeApp` 注册多任务、共享全局 `ByteSemaphore`/`PipelineStats`、`only` 筛选校验与统一平滑停机协调），编写 `tests/worker/test_app_and_probes.py` 验证多任务并发、探针状态码切换与指标文本格式。
- [x] 5.2 实现 `src/coffee_etl/worker/cli.py`（`coffee-etl run <module:attr> [--only] [--workers] [--probe-host] [--probe-port]` 及 `coffee-etl audit query` / `coffee-etl audit stats`），在 `src/coffee_etl/worker/__init__.py` 导出 Worker API（`src/coffee_etl/__init__.py` 仅导出纯 ETL 与可观测性公共 API），编写 `tests/worker/test_cli.py` 验证单/多进程启动参数、非法任务报错与审计检索输出。

## 6. 端到端集成测试与全量验收

- [x] 6.1 编写 `tests/integration/test_e2e_observability_and_app.py`（串联 `CoffeeApp` + 多 `BasePipeline` + `LocalSqliteAuditSink` + `ProbeServer` + CLI 审计检索完整闭环），运行 `uv run pytest`、`uv run ruff check .` 与 `uv run pyright` 验证全部通过且零告警。

## Workflow follow-up

- 本变更全部任务完成后，运行 `openspec verify observability-and-cli` 并执行 `openspec archive observability-and-cli` 将 `observability-and-audit`、`app-probes-and-cli` 与 `async-runtime` 增量规范归档至主 specs。

> 实现假设：多进程模式下（`--workers N` 且 `N > 1`）当指定正数 `--probe-port` 时按 `probe_port + worker_index` 递增绑定探针端口，`PipelineStats` 与 `AuditEvent` 均以 `TaskEnvelope.received_at` 的日期作为日汇总与成功审计事件默认归属日期。
