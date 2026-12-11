# Design

## Context

`coffee-etl` 已完成 `core` 契约、`Engine` 调度、`extract/transform` 双模式解析清洗与 `SqlBatchSink` 批写。Change #4（`sources-and-resolvers`）在 `src/coffee_etl/adapters/sources/` 与 `src/coffee_etl/adapters/resolvers/` 中落地生产外部源与延迟加载解析器，严格遵守 `adapters -> core` 单向依赖约束。

## Goals / Non-Goals

**Goals:**
- 实现 `KafkaSource`、`RedisStreamSource`、`HttpPollSource`、`OssScanSource`、`PushSource` 与 `CheckpointStore`，覆盖流式队列、接口轮询、对象存储扫描与嵌入式宿主调度器 4 类场景。
- 实现 `CompositeResolver`、`InlineResolver`、`FileResolver`、`HttpResolver`、`OssResolver`，严格遵循 Claim-Check 延迟拉取，并在超阈值时支持流式分块输出。
- 所有外部客户端依赖均为可选 extras，并支持注入协议级客户端/Transport，实现零外部 Docker 服务下的 100% 自动化单测与集成测试。

**Non-Goals:**
- 不在 Change #4 中引入 `structlog` 生产路由或 CLI 命令行（归属 Change #5）。

## Decisions

### 1. 模块布局与可选依赖分组

```text
src/coffee_etl/adapters/
├── sources/
│   ├── __init__.py
│   ├── offset_tracker.py   # PartitionOffsetTracker（O(1) 连续水位推进）
│   ├── checkpoint.py       # CheckpointStore 协议 + MemoryCheckpointStore / FileCheckpointStore
│   ├── push.py             # PushSource（有界 asyncio.Queue + on_ack/on_nack 回调）
│   ├── kafka.py            # KafkaSource（aiokafka 延迟导入 + 注入式测试）
│   ├── redis_stream.py     # RedisStreamSource（redis.asyncio XREADGROUP / XACK）
│   ├── http_poll.py        # HttpPollSource（httpx 轮询 + 游标断点）
│   └── oss_scan.py         # OssScanSource（S3/OSS ListObjectsV2 扫描 + 游标断点）
└── resolvers/
    ├── __init__.py
    ├── composite.py        # CompositeResolver（按 scheme 路由）
    ├── inline.py           # InlineResolver
    ├── file.py             # FileResolver（支持 stream_threshold_bytes 分块流）
    ├── http.py             # HttpResolver（httpx + 状态码瞬时/永久分类）
    └── oss.py              # OssResolver（S3/OSS GetObject + 流式分块切换）
```

`pyproject.toml` 新增可选扩展：`kafka = ["aiokafka>=0.11"]`、`redis = ["redis>=5.0"]`、`http = ["httpx>=0.27"]`、`oss = ["aioboto3>=13.0"]`、`sources = [...]`；`dev` 组安装 `httpx>=0.27`（`aiokafka`/`redis`/`aioboto3` 采用延迟导入 + 轻量协议抽象，无需真实 broker 即可通过 Fake Client 全覆盖测试）。

### 2. `PartitionOffsetTracker` 算法与边界处理

高并发异步消费下，同一 `(topic, partition)` 的 Offset `100, 101, 102` 可能乱序确认。
- 每个分区维护：
  - `pending: set[int]`（已拉取但尚未 ack 的所有 offset）
  - `completed: set[int]`（已 ack 但受限于更小 offset 仍未提交的高位 offset）
  - `next_pending_order` 或使用堆/最小未完成指针 `low_watermark`：
    - `track(tp, offset)`：将 `offset` 加入 `pending`（若 `pending` 原为空且未初始化则记录起始基准）。
    - `mark_done(tp, offset) -> int | None`：从 `pending` 移除 `offset`，放入 `completed`；若此时满足推进条件（存在 `completed` 中的连续区间从最小待提交水位开始连续），推进连续水位并清理已提交的 `completed` 元素，返回 `commit_offset = max_contiguous + 1`；否则返回 `None`。
- 用最小堆 `heapq` 维护该分区所有已拉取但尚未提交的 offset，配合 `done_set: set[int]`：每次 `mark_done` 加入 `done_set`，循环检查 `heap[0] in done_set`，命中即 `heappop` 并记录 `last_committed = popped + 1`。时间复杂度均摊 `O(log N)`，逻辑零死角。

### 3. `OssResolver` 协议抽象与流式切换

- 定义极简的 `AsyncObjectStorageClient` 协议（`get_object(bucket, key)` / `list_objects(...)`），内置默认适配 `aioboto3`（兼容阿里云 OSS S3 协议 / MinIO / AWS S3），同时允许用户传入自定义 OSS SDK 客户端（如 `oss2` 异步包装）。
- `OssResolver` 构造参数 `stream_threshold_bytes: int = 4 * 1024 * 1024`（默认 4MB）：当 `ref.size_bytes` 或响应 `Content-Length` 超过阈值时返回分块 `AsyncIterator[bytes]`，否则返回 `bytes`。

## Risks / Trade-offs

- **[Risk] `HttpPollSource` 或 `OssScanSource` 轮询遇到临时网络抖动导致整个 Worker 退出** → **Mitigation**: 轮询源内部对瞬时网络异常执行退避重试并记录错误，不轻易中断主拉取循环；仅遇到不可恢复配置错误（401/403/404）才抛出 `PermanentError`。
- **[Risk] `PushSource` 在宿主要求关闭时队列仍有未处理任务** → **Mitigation**: `PushSource.close()` 关闭提交入口并允许 `fetch()` 消费完已入队信封后再退出，配合 `Engine` 的 `ShutdownCoordinator` 排空落库。
