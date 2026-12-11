# Proposal

## Why

前三个里程碑已经完成了异步调度内核、双模式解析清洗与 SQL 批写持久化，但目前尚缺乏连接生产级外部数据源与远端大对象存储的官方适配器。为了支持用户从 Kafka、Redis Streams、HTTP 接口、OSS/S3 对象存储以及嵌入式宿主调度器拉取或接收任务，并在拿到字节背压预算后才延迟加载大体积 HTML/JSON，需要落地正交的 `TaskSource` 与 `PayloadResolver` 适配器套件。

## What Changes

- 实现 5 类内置 `TaskSource` 适配器及通用基础设施：
  - `PartitionOffsetTracker`：Kafka 分区连续水位跟踪器，解决高并发异步乱序完成时的 Offset 提交安全问题。
  - `KafkaSource`：强制关闭客户端自动提交（`enable_auto_commit=False`），基于连续水位推进提交 Offset。
  - `RedisStreamSource`：基于 Redis Streams `XREADGROUP` 消费组拉取与 `XACK` 确认。
  - `HttpPollSource` 与 `OssScanSource`：配合可插拔 `CheckpointStore`（内存/本地文件）支持分页/对象游标断点续传；`OssScanSource` 扫描阶段仅产出轻量 `PayloadRef(scheme="oss")` 而不提前下载对象体。
  - `PushSource`：面向嵌入式宿主调度器的有界推模式源，提供 `submit(envelope)` 异步背压提交与 `on_ack`/`on_nack` 回调。
- 实现 5 类内置 `PayloadResolver` 延迟加载器：
  - `CompositeResolver`：按 `PayloadRef.scheme` 自动路由分发，未注册 scheme 抛出 `PermanentError`。
  - `InlineResolver` 与 `FileResolver`：直接读取内联字节或异步读取本地文件（支持超阈值流式分块）。
  - `HttpResolver`：基于 `httpx.AsyncClient` 延迟拉取，自动区分 `429/5xx/超时`（`TransientError`）与 `4xx`（`PermanentError`）。
  - `OssResolver`：支持 OSS/S3 延迟按需下载与超大对象异步字节流（`AsyncIterator[bytes]`）模式，区分瞬时网络异常与永久对象缺失（404/NoSuchKey）。

### Non-goals（本变更明确不做）

- 不包含 `structlog` 双分流日志配置、三档 `AuditSink` 与 `PipelineStats` 日汇总（归属 Change #5 `observability-and-cli`）。
- 不包含 `CoffeeApp` 多源容器、`coffee-etl run` CLI 启动器及 `/healthz`/`/readyz`/`/metrics` 运维探针（归属 Change #5 `observability-and-cli`）。

## Capabilities

### New Capabilities
- `task-sources`: 提供 `KafkaSource`（含分区连续水位 Ack）、`RedisStreamSource`、`HttpPollSource`、`OssScanSource`（含 `CheckpointStore`）与嵌入式 `PushSource` 任务源适配器。
- `payload-resolvers`: 提供按 Scheme 路由的 `CompositeResolver` 以及 `InlineResolver`、`FileResolver`、`HttpResolver`、`OssResolver` 延迟按需载荷加载器。

### Modified Capabilities
<!-- 不修改既有核心契约、运行时、清洗与批写规范 -->

## Impact

- 更新 `pyproject.toml`：新增可选扩展 `[kafka]`（`aiokafka>=0.11`）、`[redis]`（`redis>=5.0`）、`[http]`（`httpx>=0.27`）、`[oss]`（`aioboto3>=13.0`）与 `[sources]`，并在 `dev` 组中安装 `httpx>=0.27` 用于无外部服务测试。
- 新增 `src/coffee_etl/adapters/sources/` 与 `src/coffee_etl/adapters/resolvers/` 模块，严格仅依赖 `core` 契约与协议。
