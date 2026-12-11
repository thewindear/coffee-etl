# Proposal

## Why

前四个里程碑（`bootstrap-core-runtime`、`extract-and-transform`、`sql-batch-sink`、`sources-and-resolvers`）已经完成了异步调度内核、双模式解析清洗、SQL 批写持久化以及外部数据源与延迟载荷加载器，但目前缺乏生产级结构化双通道日志、敏感信息脱敏护栏、可插拔三档审计落盘、数据质量日汇总，以及统一的多源并发容器、K8s 运维探针与 CLI 启动器。作为五阶段演进路线的收官里程碑（Change #5），本变更补齐可观测性与生产部署运行形态，使 `coffee-etl` 具备开箱即用的生产可运维能力。

## What Changes

- **双通道可观测性与脱敏（`src/coffee_etl/observability/`）**：
  - 基于 `structlog` 实现双分流日志配置，严格分离 `log_type="system"`（Worker 启停、连接池、平滑重启等系统生命周期日志）与 `log_type="audit"`（统一 `AuditEvent` 审计日志）；
  - 内置脱敏处理器：支持配置密钥与 URL/DSN 凭据遮蔽（如 `password`、`token`、`secret`、`api_key` 及 `scheme://user:pass@host`），以及对 `raw_snippet` 执行 PII 脱敏（手机号、邮箱、身份证号与自定义正则规则）；
  - 新增 `PipelineStats` 数据质量日汇总器，按 `(pipeline, event_date)` 实时聚合 `fetched`、`clean_success`、`degraded_success`（有损成功：触发空值兜底/截断/字段告警后成功落库）、`filtered`、`failed` 与各目标表写入行数，支持快照导出；
  - 新增 `SuccessLogMode`（`off` / `sample` / `all`）枚举及采样率控制成功记录的审计日志输出。
- **三档可插拔 `AuditSink`（`src/coffee_etl/adapters/audit/`）**：
  - **一档 `StructlogAuditSink`**（默认）：零额外数据库压力，将脱敏后的 `AuditEvent` 以 `log_type="audit"` 输出至结构化日志流，便于对接 ELK / Loki / SLS / ClickHouse；
  - **二档本地轻量持久化**：`LocalJsonlAuditSink`（按天滚动 JSONL 文件）与 `LocalSqliteAuditSink`（基于标准库 `sqlite3` + `asyncio.to_thread` 的 WAL 模式本地数据库，带索引支持按日期/流水线/严重级别/问题码/追踪 ID 检索）；
  - **三档 `DbGuardedAuditSink`**：基于 SQLAlchemy 2.0 Async Core 写入远端 MySQL/PostgreSQL/SQLite 审计表，内置令牌桶速率限流、采样率控制、微批写入与 `purge_expired()` TTL 过期清理护栏。
- **`Engine` 可观测性集成（`src/coffee_etl/worker/engine.py`）**：
  - `Engine` 与 `EngineConfig` 支持注入共享外部 `ByteSemaphore` 与 `PipelineStats`，新增 `success_log_mode` 与 `success_sample_rate` 配置；
  - 在 5 阶段流水线执行与结算点自动记录系统生命周期日志、区分 `clean_success` 与 `degraded_success` 并更新 `PipelineStats`。
- **`CoffeeApp` 多源容器、HTTP 探针与 CLI（`src/coffee_etl/worker/`）**：
  - `CoffeeApp`（`worker/app.py`）：单入口注册多条 `BasePipeline` 或 `Engine`，共享全局 `ByteSemaphore` 内存预算与 `PipelineStats`，统一编排 `SIGTERM`/`SIGINT` 平滑排空，支持按任务名子集（`only`）运行；
  - `ProbeServer`（`worker/health.py`）：基于 `asyncio.start_server` 的轻量异步 HTTP 探针服务，提供 `/healthz`（存活检查）、`/readyz`（就绪检查，排空或停机时返回 `503`）与 `/metrics`（Prometheus 文本格式指标）；
  - `coffee-etl` CLI（`worker/cli.py`）：提供 `coffee-etl run <module:attr> [--only <task>] [--workers N] [--probe-host] [--probe-port]`（支持单进程多任务并发与 `--workers N` 多进程模式信号转发）以及 `coffee-etl audit query` / `coffee-etl audit stats` 检索本地 SQLite/JSONL 审计记录。

### Non-goals（本变更明确不做）

- 不引入重型 Web 框架（如 FastAPI、uvicorn、aiohttp）或独立的 Prometheus 客户端守护进程，探针与指标由标准库 `asyncio` 轻量实现；
- 不自建中心化调度控制面或 Web 管理后台，保持无中心 Stateless Worker 定位；
- 不自动修改用户业务目标表 DDL。

## Capabilities

### New Capabilities
- `observability-and-audit`: 提供基于 `structlog` 的系统/审计双分流日志、配置密钥与 PII 脱敏、`PipelineStats` 数据质量日汇总与 `SuccessLogMode`，以及三档可插拔 `AuditSink`（`StructlogAuditSink`、`LocalJsonlAuditSink`、`LocalSqliteAuditSink`、`DbGuardedAuditSink`）。
- `app-probes-and-cli`: 提供 `CoffeeApp` 多任务并发容器（共享内存预算与平滑重启协调）、轻量 HTTP 运维探针（`/healthz`、`/readyz`、`/metrics`）以及 `coffee-etl` 命令行工具（`run` 与 `audit query/stats`）。

### Modified Capabilities
- `async-runtime`: 扩展 `Engine` 与 `EngineConfig`，支持共享外部 `ByteSemaphore` 与 `PipelineStats` 注入、配置 `SuccessLogMode` 成功审计采样，并在 5 阶段结算时精准统计 `clean_success`、`degraded_success`、`filtered`、`failed` 与各表写入行数。

## Impact

- 更新 `pyproject.toml`：核心依赖新增 `structlog>=24.0`，可选 `[worker]` extra 新增 `typer>=0.12`，并在 `[project.scripts]` 中注册 `coffee-etl = "coffee_etl.worker.cli:main"`。
- 新增模块：`src/coffee_etl/observability/`（`logging.py`、`redaction.py`、`stats.py`）与 `src/coffee_etl/adapters/audit/`（`structlog_sink.py`、`local_jsonl.py`、`local_sqlite.py`、`db_guarded.py`）。
- 扩展模块：`src/coffee_etl/worker/engine.py`，新增 `src/coffee_etl/worker/app.py`、`src/coffee_etl/worker/health.py`、`src/coffee_etl/worker/cli.py`，在 `src/coffee_etl/worker/__init__.py` 导出 Worker API，并在 `src/coffee_etl/__init__.py` 导出纯 ETL 与可观测性公共 API。
