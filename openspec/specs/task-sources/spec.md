# task-sources Specification

## Purpose

提供连接 Kafka、Redis Streams、HTTP 轮询接口、OSS 对象存储扫描以及嵌入式宿主调度器的标准异步任务源适配器，确保在无中心高并发场景下实现断点续传与 At-Least-Once 安全确认。

## Requirements

### Requirement: Kafka 分区连续水位跟踪与安全 Ack
Kafka 任务源 MUST 强制关闭客户端自动提交，并按 `(topic, partition)` 维护在途与已完成 Offset 集合；仅当某个分区的连续最小未完成 Offset 水位向前推进时，才向 Kafka 提交新 Offset（`next_offset = max_contiguous + 1`）。

#### Scenario: 乱序完成时不提前提交高 Offset
- **WHEN** 同一分区依次拉取 Offset 100、101、102，且 102 先于 100 完成并触发 `ack()`
- **THEN** 系统 MUST 暂不提交 Offset 103，直到 100 与 101 均完成确认后才一次性提交 103

### Requirement: Redis Streams 消费组拉取与 XACK
Redis Streams 任务源 MUST 基于 `XREADGROUP` 从指定消费组拉取消息并产出 `TaskEnvelope`，仅在引擎调用 `ack()` 后执行 `XACK`。

#### Scenario: 成功确认后执行 XACK
- **WHEN** 消费组拉取一条消息并在落库完成后触发 `ack(envelope)`
- **THEN** 系统 MUST 调用对应流与消费组的 `XACK` 完成消息确认

### Requirement: HTTP 轮询与 OSS 扫描断点续传
HTTP 轮询源与 OSS 扫描源 MUST 支持结合可插拔 `CheckpointStore` 保存和恢复分页或对象 Key 游标，且 OSS 扫描阶段仅产出携带 `PayloadRef(scheme="oss", size_bytes=...)` 的轻量任务信封，不得提前下载对象体。

#### Scenario: OSS 扫描延迟加载与断点恢复
- **WHEN** OSS 扫描源列举一批对象并确认前 N 个任务后重启，且存在保存的 Checkpoint
- **THEN** 扫描源 MUST 从 Checkpoint 游标继续扫描后续对象，且扫描期间不拉取对象内容字节

### Requirement: 推模式嵌入式任务源
系统 MUST 提供有界异步队列驱动的 `PushSource`，允许嵌入式宿主调度器通过 `submit(envelope)` 施加背压投递任务，并通过 `on_ack` / `on_nack` 回调接收引擎处理结果。

#### Scenario: 宿主调度器推送任务并接收 Ack 回调
- **WHEN** 宿主代码调用 `submit(envelope)` 将任务推入 `PushSource`，引擎完成落库并调用 `ack()`
- **THEN** `PushSource` MUST 触发注册的 `on_ack(envelope)` 回调，并在关闭时排空队列
