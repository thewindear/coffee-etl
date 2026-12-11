# Design

## Context

`coffee-etl` 已在前四个里程碑中完成 `core` 核心契约与 `ByteSemaphore`、`Engine` 5 阶段调度与平滑停机、`extract/transform` 双模式解析与 `FieldContext`、`SqlBatchSink` 批写与熔断，以及 `TaskSource`/`PayloadResolver` 生产适配器（详见 `proposal.md`）。Change #5（`observability-and-cli`）作为收官变更，需要在严格遵守分层单向依赖（`worker -> etl -> observability/transform/extract -> core`，`adapters -> core/observability` 禁止反向依赖 `worker`）的前提下，补齐结构化双通道日志与脱敏、三档可插拔 `AuditSink`、`PipelineStats` 与 `Engine` 埋点、`CoffeeApp` 多源容器、轻量 HTTP 探针及 `coffee-etl` CLI。

## Goals / Non-Goals

**Goals:**
- 建立 `src/coffee_etl/observability/` 模块，提供 `structlog` 双分流日志配置、敏感配置与 PII 脱敏处理器、`SuccessLogMode` 及 `PipelineStats` 日汇总器。
- 建立 `src/coffee_etl/adapters/audit/` 模块，提供三档可插拔 `AuditSink`（`StructlogAuditSink`、`LocalJsonlAuditSink`、`LocalSqliteAuditSink`、`DbGuardedAuditSink`）。
- 扩展 `Engine` 与 `EngineConfig`，支持共享 `ByteSemaphore` / `PipelineStats` 与 Fan-out 精准一次性结算统计。
- 建立 `CoffeeApp`、`ProbeServer`（`/healthz`、`/readyz`、`/metrics`）与 `coffee-etl` CLI（`run`、`audit query`、`audit stats`），实现开箱即用的单进程多任务并发与 `--workers N` 多进程部署能力。

**Non-Goals:**
- 不引入 FastAPI、uvicorn、aiohttp 等重型 Web 框架，也不引入 `prometheus-client` 外部进程或重型依赖；探针与指标文本序列化由标准库 `asyncio` 原生实现。
- 不自建中心化调度控制面或修改用户业务目标表 DDL。

## Decisions

### 1. 模块布局与严格单向依赖

```text
src/coffee_etl/
├── observability/
│   ├── __init__.py
│   ├── logging.py          # configure_logging(), get_system_logger(), get_audit_logger()
│   ├── redaction.py        # RedactionConfig, redact_mapping(), redact_dsn(), redact_pii(), redact_audit_event()
│   └── stats.py            # SuccessLogMode, DailyPipelineStats, PipelineStats
├── adapters/
│   └── audit/
│       ├── __init__.py
│       ├── structlog_sink.py   # 一档：StructlogAuditSink（默认，零 DB 压力）
│       ├── local_jsonl.py      # 二档：LocalJsonlAuditSink（按天 JSONL 滚动）
│       ├── local_sqlite.py     # 二档：LocalSqliteAuditSink（sqlite3 + asyncio.to_thread + WAL + 检索）
│       └── db_guarded.py       # 三档：DbGuardedAuditSink（SQLAlchemy Async Core + 限流/采样/微批/TTL）
└── worker/
    ├── engine.py           # 扩展：共享 ByteSemaphore/PipelineStats、SuccessLogMode、阶段埋点
    ├── app.py              # CoffeeApp 多源容器（共享预算 + 统一平滑停机）
    ├── health.py           # ProbeServer（asyncio.start_server 轻量 HTTP /healthz, /readyz, /metrics）
    └── cli.py              # Typer CLI（coffee-etl run / audit query / audit stats，依赖 coffee-etl[worker]）
```

**依赖约束**：
- `observability` 仅依赖 `core`（`AuditEvent` 等契约）与 `structlog`。
- `adapters/audit` 仅依赖 `core`、`observability.redaction`/`observability.logging` 与各自持久化驱动（`LocalSqliteAuditSink` 仅用标准库 `sqlite3`，`DbGuardedAuditSink` 复用可选 `sqlalchemy`）。
- `worker` 编排 `Engine`、`CoffeeApp`、`ProbeServer` 与 CLI（不污染顶层纯 ETL 导出 `coffee_etl.__init__`）。

### 2. `structlog` 双通道配置与脱敏处理器链

- **双分流标识**：`get_system_logger()` 与 `get_audit_logger()` 默认绑定 `log_type="system"` 与 `log_type="audit"`，使下游日志采集器（ELK / Loki / SLS / ClickHouse）可直接按 `log_type` 分流索引。
- **处理器链**：集成 `TimeStamper(fmt="iso", utc=True)`、`add_log_level`、自定义 `redact_log_processor`（在渲染前对事件字典递归执行敏感键遮蔽与 DSN 密码遮蔽），以及根据 `json_format: bool` 选择 `JSONRenderer(serializer=...)`（优先 `orjson`）或 `ConsoleRenderer`。
- **PII 脱敏（`redaction.py`）**：提供默认正则规则覆盖中国大陆手机号、邮箱、18 位身份证号，并支持通过 `RedactionConfig` 注入额外敏感键名或自定义正则；同时对 `AuditEvent.raw_snippet` 提供独立脱敏函数 `redact_audit_event(event)`，保证无论进入日志流、本地文件还是远端 DB 的 `raw_snippet` 均不泄露明文 PII。

### 3. `PipelineStats` 与 `Engine` 1 对多 Fan-out 精准结算

- **问题**：单条 `TaskEnvelope` 在 `transform` 阶段可能拆分出 `N` 个不同目标表的模型，分别进入多个微批缓冲并分批完成写入。若在每次 `write_batch` 完成时直接递增成功数，会导致同一条源信封被重复统计 `N` 次。
- **方案**：在 `Engine` 内部 `_EnvelopeTracker` 上记录 `had_field_warning: bool` 与 `written_rows_by_table: dict[str, int]`。
  - 在 `_transform_and_validate` 结束收集 `ctx.events` 时，若存在 `severity in (WARNING, ERROR)` 的字段级事件，则标记 `tracker.had_field_warning = True`。
  - 在 `_complete_trackers` / `_handle_batch_failure` 推进 `pending_rows` 时，累计写入成功的表行数；**仅当 `tracker.pending_rows == 0` 且在 `_try_ack` 结算瞬间（`not tracker.settled`）**，才对 `PipelineStats` 提交一次状态结算（`clean_success` 或 `degraded_success`）及对应的 `written_rows_by_table`。
  - 若任务在 `pre_validate` 返回 `False` 或 `transform` 产出 0 条记录且无异常，计为 `filtered`；若进入 `_handle_envelope_failure` 或批写部分/全部失败导致该信封失败，计为 `failed`。
- **SuccessLogMode**：支持 `off`、`sample`、`all`；在整条信封成功结算时，按配置概率发射一条 `scope=RECORD, severity=INFO, issue_code="PIPELINE_SUCCESS"` 的 `AuditEvent`。

### 4. 三档 `AuditSink` 的护栏与检索设计

- **`StructlogAuditSink`**：每次 `emit` 先调用 `redact_audit_event(event)`，再通过 `log_type="audit"` 的 `structlog` logger 输出结构化字段。
- **`LocalJsonlAuditSink`**：按 `event.event_date.isoformat()` 路由至 `<dir>/audit-YYYY-MM-DD.jsonl`，内部缓冲配合异步锁（或 `asyncio.to_thread` 刷盘），支持 `flush()`/`close()` 及独立读取辅助方法供 CLI `audit query/stats` 复用。
- **`LocalSqliteAuditSink`**：使用 Python 标准库 `sqlite3` 开启 `WAL` 模式并建立 `(event_date, pipeline, severity, issue_code, trace_id)` 索引；所有写入与查询通过单线程执行/异步锁序列化并包裹 `asyncio.to_thread`，避免阻塞事件循环且无需外部驱动依赖。提供 `query(...)` 与 `stats(...)` 方法供 CLI 直接调用。
- **`DbGuardedAuditSink`**：基于 SQLAlchemy 2.0 Async Core 操作审计表（表名默认 `coffee_etl_audit_events`）。内置三层护栏：
  1. 采样率（`sample_rate`）与令牌桶速率限流（`max_events_per_sec`），超出直接丢弃并累计内部 `dropped_count`；
  2. 微批缓冲（`batch_size` / `flush_interval_ms`）减少 DB 往返；
  3. `purge_expired(retention_days)` 按 `event_date` 清理过期记录，防止审计表无限膨胀。

### 5. `ProbeServer`、`CoffeeApp` 与 `coffee-etl` CLI 多进程策略

- **`ProbeServer`**：使用 `asyncio.start_server` 读取 HTTP 请求首行并路由 `GET /healthz`（返回 `200 {"status": "ok"}`）、`GET /readyz`（`CoffeeApp` 处于 `RUNNING` 返回 `200`，进入 `DRAINING`/`FLUSHING`/`STOPPED` 返回 `503`）与 `GET /metrics`（遍历 `PipelineStats.snapshot()` 输出 Prometheus 文本格式 Counter/Gauge，并暴露 `coffee_etl_app_ready`）。
- **`CoffeeApp`**：支持 `add(name, pipeline_or_engine, ...)` 注册多个任务；内部维护共享 `ByteSemaphore`、`PipelineStats` 与全局 `ShutdownCoordinator`。启动时若传入 `only: Sequence[str]`，先校验所有名称均已注册（否则抛出 `ValueError`），再并发调度各任务的 `Engine.run()` 并联动 `ProbeServer`。收到停止信号后，向所有已启动 `Engine` 广播 `request_shutdown()` 并等待全部优雅排空退出。
- **CLI 多进程（`coffee-etl run --workers N`）**：
  - `N == 1`（默认）：在当前进程运行 `asyncio.run(app.run(...))`，若配置了 `--probe-port` 则直接绑定。
  - `N > 1`：主进程通过 `multiprocessing` 启动 `N` 个独立子进程并转发 `SIGTERM`/`SIGINT`；为避免多进程抢占同一探针端口触发 `EADDRINUSE`，多 worker 模式下若指定了 `--probe-port`，默认按 `probe_port + worker_index` 递增偏移绑定（若 `--probe-port 0` 或未开启则不绑定探针）。

## Risks / Trade-offs

- **[Risk] 审计落盘异常或 DB 审计表抖动拖垮主 ETL 流水线** → **Mitigation**: `Engine._emit_audit` 已对 `AuditSink.emit` 进行异常隔离，同时 `DbGuardedAuditSink` 通过令牌桶限流与采样在源头削峰，确保主链路吞吐与 Ack 不受审计下游影响。
- **[Risk] `--workers N` 多进程模式在 macOS/Windows 默认 `spawn` 方式下要求目标对象可导入** → **Mitigation**: CLI 通过 `module:attr` 字符串路径在每个子进程内独立动态 `importlib.import_module` 加载 `CoffeeApp`，天然兼容 `spawn` 与 `fork`，无需跨进程 pickle `CoffeeApp` 实例。
- **[Risk] `LocalSqliteAuditSink` 高并发写入触发 `database is locked`** → **Mitigation**: 开启 `WAL` 模式并使用 `asyncio.Lock` 串行化批写事务，单次微批提交多个事件大幅降低锁竞争。
