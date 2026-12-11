# pure-etl-runner Specification

## Purpose

提供与 Worker 运行时、任务源轮询、微批攒批及 CLI 彻底解耦的纯 ETL 编排层（`coffee_etl.etl`），使同一份 `BasePipeline` 业务定义既可作为独立纯 ETL 库在同步/异步宿主代码（如 `coffee-scheduler-worker`、FastAPI、脚本）中直接嵌入运行，也可被 `coffee_etl.worker` 组合为独立高并发 Worker。

## Requirements

### Requirement: 纯 ETL 与 Worker 运行时分层解耦
系统 MUST 将纯 ETL 编排层（`coffee_etl.etl`）与 Worker 运行时（`coffee_etl.worker`）彻底分离：顶层 `from coffee_etl import ...` 仅导出纯 ETL 资产，CLI 依赖 `typer` 归属可选依赖 `coffee-etl[worker]`。

#### Scenario: 顶层导入不包含 Worker 与 CLI 组件
- **WHEN** 调用方执行 `from coffee_etl import ...` 或检查 `coffee_etl.__all__`
- **THEN** 系统 MUST 导出 `BasePipeline`、`PipelineRunner`、`ProcessResult`、`RetryPolicy`、`SampleRunResult` 等纯 ETL 符号，且不包含 `Engine`、`EngineConfig`、`CoffeeApp`、`ProbeServer`、`ShutdownCoordinator`

#### Scenario: Worker 运行时显式按需引入
- **WHEN** 调用方需要独立 Worker、多源容器或探针服务
- **THEN** 调用方 MUST 通过 `from coffee_etl.worker import Engine, EngineConfig, CoffeeApp, ...` 显式导入并组合

### Requirement: `PipelineRunner` 异步单条与并发批量执行
系统 MUST 通过 `PipelineRunner.process()` 与 `process_many()` 提供无外部循环/信号接管的纯 ETL 异步执行路径，支持 `bytes`、`str`、`Path`、`PayloadRef` 与 `TaskEnvelope` 输入、延迟 `PayloadResolver` 拉取、`ParseExecutor` 线程池解析、1–4 阶段校验转换、自动 `AuditSink`/`PipelineStats` 上报及可选单次直写 `Sink`。

#### Scenario: 嵌入外部异步调度器并发处理不阻塞事件循环
- **WHEN** 宿主异步框架（如 `coffee-scheduler-worker` 的 `WorkerApp`）在多个并发协程中共享同一个 `PipelineRunner`（配置 `ParseExecutor`、`CompositeResolver`、`AuditSink`）调用 `await runner.process(...)`
- **THEN** 系统 MUST 在线程池中完成 HTML/JSON 解析、自动收集并发送字段级与记录级 `AuditEvent`，并返回结构化 `ProcessResult`（或按 `raise_on_error=True` 抛出异常）

#### Scenario: 传入可选 Sink 时单次直写落库
- **WHEN** `PipelineRunner` 构造时显式传入了 `sink` 且单条输入经清洗后产出多表模型
- **THEN** `await runner.process(...)` MUST 按表直接调用 `sink.write_batch()` 落库（不攒跨任务微批）并在 `ProcessResult.written_rows_by_table` 中返回写入行数

#### Scenario: `process_many` 并发执行并保持输入顺序
- **WHEN** 调用方执行 `await runner.process_many(items, concurrency=N)`
- **THEN** 系统 MUST 使用有界并发处理所有输入，并按与输入严格一致的顺序返回 `list[ProcessResult]`

### Requirement: `PipelineRunner` 零事件循环纯同步路径
系统 MUST 提供 `PipelineRunner.process_sync()`（及 `BasePipeline.process_sync()`），在不创建 `asyncio` 事件循环的前提下完成本地数据解析、清洗、校验与同步审计落盘，并对不兼容的异步组件给出明确报错。

#### Scenario: 纯同步执行内存与本地文件样本
- **WHEN** 调用方对内存 `bytes`/`str` 或本地 `Path`/`file://` 输入调用 `process_sync()`，且仅挂载支持 `emit_sync()` 的审计端（如 `StructlogAuditSink`、`LocalJsonlAuditSink`、`MemoryAuditSink`）
- **THEN** 系统 MUST 同步完成解析清洗、写入审计事件并返回 `ProcessResult`，全程不启动事件循环

#### Scenario: 传入异步组件或远端 URI 时显式拒绝
- **WHEN** 在 `process_sync()` 中配置了异步 `Sink`、自定义异步 `PayloadResolver`、不支持 `emit_sync()` 的 `AuditSink`、异步 `BasePipeline` 钩子或非 `inline`/`file` 的 `PayloadRef`
- **THEN** 系统 MUST 立即抛出 `TypeError` 提示调用方改用 `await runner.process()`

### Requirement: Worker 组合复用纯 ETL 核
`coffee_etl.worker.Engine`（含 `Engine.from_pipeline()`）与 `CoffeeApp` MUST 在内部组合 `PipelineRunner` 执行 1–4 阶段，避免重复实现并保证 `AuditEvent` 与 `PipelineStats` 只在 Worker 结算点统一统计一次。

#### Scenario: Engine 委托 PipelineRunner 执行 1–4 阶段且不重复记账
- **WHEN** `Engine` 通过 `Engine.from_pipeline(pipeline, ...)` 或 `Engine(pipeline=..., ...)` 处理源任务
- **THEN** 1–4 阶段 MUST 由内部 `PipelineRunner(..., record_stats=False)` 执行，`Engine` 仅负责 `TaskSource` 拉取、`ByteSemaphore`、多表微批聚合、批后 `Ack`、`ErrorSink` 与唯一一次 `PipelineStats` 结算
