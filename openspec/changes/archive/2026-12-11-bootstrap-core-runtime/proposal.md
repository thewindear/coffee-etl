# Proposal

## Why

`coffee-etl` 需要从 0 到 1 建立一个轻量、强类型、无中心的高并发异步 ETL 内核底座。在引入具体的 HTML/JSON 解析器、MySQL/PostgreSQL 批写适配器以及 Kafka/Redis/OSS 外部源之前，必须先确立不可变的核心协议契约、字节级背压控制、5 阶段异步管道编排、1 对多 Fan-out 批后 Ack 协同以及平滑停机机制，确保后续所有模块在清晰的单向分层架构上独立演进。

## What Changes

- 初始化基于 `uv` 与 `src/coffee_etl/` 布局的 Python >=3.11 工程脚手架（集成 `ruff`、`pyright`、`pytest-asyncio`、`pydantic >= 2.0`）。
- 建立 `core` 层零重依赖核心契约（`TaskEnvelope`、`PayloadRef`、`Stage`、`AuditEvent`、`WriteMode`、`ErrorKind`）与正交异步协议（`TaskSource`、`PayloadResolver`、`Sink`、`AuditSink`、`ErrorSink`），以及瞬时/永久异常体系（`TransientError`、`PermanentError`）。
- 实现 `ByteSemaphore` 字节级背压控制器，按内存字节预算而非条数限制在途大文档。
- 实现 `runtime` 层 5 阶段异步管道编排引擎（`FETCH & PARSE` -> `PRE_VALIDATE` -> `TRANSFORM` -> `VALIDATE` -> `LOAD`）、1 对 0/1/N 多表 Fan-out 自动路由、跨表微批引用计数批后统一 `ack()` 协同、瞬时故障指数退避重试与永久异常隔离至 `ErrorSink`。
- 实现 `ShutdownCoordinator` 平滑重启协调器（捕获 `SIGTERM`/`SIGINT`，执行“停拉 -> 排空在途 -> 微批刷盘 -> 提交最终 Ack”）。
- 提供零中间件纯内存测试替身套件（`MemorySource`、`MemoryResolver`、`MemorySink`、`MemoryAuditSink`、`MemoryErrorSink`），跑通端到端高并发异步测试闭环。

### Non-goals（本变更明确不做）

- 不包含具体 HTML/JSON 解析器（`selectolax`/`orjson`/`ijson`/`lxml`）与 `FieldContext` 清洗器（归属 Change #2 `extract-and-transform`）。
- 不包含 MySQL/PostgreSQL SQLAlchemy 2.0 批写 `Sink`、表结构校验、`WriteMode` SQL 方言生成与二分毒丸隔离（归属 Change #3 `sql-batch-sink`）。
- 不包含 Kafka/Redis/HTTP/OSS 外部源与远端 `PayloadResolver`（归属 Change #4 `sources-and-resolvers`）。
- 不包含 `structlog` 生产配置、`PipelineStats` 日汇总、`CoffeeApp` 多源容器、CLI 启动器及 `/healthz`/`/readyz`/`/metrics` 探针（归属 Change #5 `observability-and-cli`）。

## Capabilities

### New Capabilities
- `core-contracts`: 定义 ETL 引擎核心数据契约（`TaskEnvelope`、`PayloadRef`、`Stage`、`AuditEvent`、`WriteMode`、`ErrorKind`）、异常分类体系及正交异步协议接口（`TaskSource`、`PayloadResolver`、`Sink`、`AuditSink`、`ErrorSink`）。
- `async-runtime`: 提供字节级背压控制（`ByteSemaphore`）、5 阶段异步管道编排、1 对 0/1/N 多表 Fan-out 与引用计数批后 Ack 协同、瞬时重试与永久异常隔离、`SIGTERM`/`SIGINT` 平滑排空停机及内存测试替身套件。

### Modified Capabilities
<!-- 初始建库阶段，无既有能力变更 -->

## Impact

- 新增项目根目录配置 `pyproject.toml`（仅包含核心运行与测试依赖：`pydantic`、`pytest`、`pytest-asyncio`、`ruff`、`pyright`）。
- 新增 `src/coffee_etl/core/`、`src/coffee_etl/runtime/`、`src/coffee_etl/testing/` 与 `tests/` 测试用例。
- 本变更为纯粹的基础内核与内存测试闭环，不修改任何外部系统或数据库环境。
