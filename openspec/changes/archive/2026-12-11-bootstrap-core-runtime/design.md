# Design

## Context

`coffee-etl` 需要构建一个零中心、异步高并发、分层单向的 ETL 内核（动机见 `proposal.md` 与全局蓝图 `docs/architecture.md`）。本设计文档聚焦 Change #1（`bootstrap-core-runtime`）的技术实现方案，覆盖 `src/coffee_etl/core/`、`src/coffee_etl/runtime/` 与 `src/coffee_etl/testing/` 三个模块，确保在不引入数据库驱动、Kafka 客户端或 HTML/JSON 解析库的情况下，完整跑通内存级异步管道闭环。

## Goals / Non-Goals

**Goals:**
- 确立 `core` 层的稳定数据契约与 `typing.Protocol` 异步接口，保证 `adapters` 仅依赖 `core`。
- 实现基于 `asyncio.Condition` 的 `ByteSemaphore`，按字节预算精确背压且避免超大单条死锁。
- 实现 `Engine` 5 阶段执行流、多表 Fan-out 微批路由与跨表引用计数 Ack 机制。
- 实现 `ShutdownCoordinator` 状态机，保证 `SIGTERM`/`SIGINT` 下不丢在途数据、不遗漏微批刷盘。
- 提供 `testing` 内存替身套件，为后续 Changes #2–#5 提供标准测试基准。

**Non-Goals:**
- 不实现真实 HTML/JSON DOM 解析（留待 Change #2）。
- 不实现 SQLAlchemy 2.0 批写与二分毒丸隔离（留待 Change #3）。
- 不实现 Kafka/Redis/HTTP/OSS 适配器（留待 Change #4）。
- 不实现 `structlog` 生产配置、`CoffeeApp` 与 CLI（留待 Change #5）。

## Decisions

### 1. 分层模块边界与核心协议签名

依赖方向严格单向：`runtime -> core`、`testing -> core`，`core` 仅依赖 Python 标准库与 `pydantic >= 2.0`。

关键异步协议（定义于 `src/coffee_etl/core/protocols.py`）：
```python
class TaskSource(Protocol):
    async def fetch(self) -> AsyncIterator[TaskEnvelope]: ...
    async def ack(self, envelope: TaskEnvelope) -> None: ...
    async def nack(self, envelope: TaskEnvelope, *, requeue: bool = True) -> None: ...
    async def close(self) -> None: ...

class PayloadResolver(Protocol):
    async def resolve(self, ref: PayloadRef) -> bytes | AsyncIterator[bytes]: ...
    async def close(self) -> None: ...

class Sink(Protocol):
    async def write_batch(self, table: str, rows: Sequence[BaseModel]) -> None: ...
    async def flush(self) -> None: ...
    async def close(self) -> None: ...

class AuditSink(Protocol):
    async def emit(self, event: AuditEvent) -> None: ...
    async def flush(self) -> None: ...
    async def close(self) -> None: ...

class ErrorSink(Protocol):
    async def write(self, envelope: TaskEnvelope, stage: Stage, error: Exception) -> None: ...
    async def flush(self) -> None: ...
    async def close(self) -> None: ...
```

**备选方案与权衡**：选择 `typing.Protocol`（结构化子类型）而非 `abc.ABC` 强制继承，使用户编写自定义 `TaskSource`（如对接自研调度系统）时无需强耦合基类，同时 `pyright` 仍能进行严格静态检查。

### 2. `ByteSemaphore` 字节级背压实现细节

在 `src/coffee_etl/core/backpressure.py` 中基于 `asyncio.Condition` 实现按字节计数的异步信号量：
- 内部状态维护 `max_bytes: int`、`used_bytes: int = 0`、`active_count: int = 0`。
- `acquire(size_bytes: int)` 规则：
  - `effective = max(size_bytes, 1)`；
  - 放行条件为 `(self.used_bytes + effective <= self.max_bytes) or (self.active_count == 0)`；
  - 这样当系统空闲（`active_count == 0`）时，即便单条文档超过 `max_bytes` 也能独占放行，**彻底杜绝超大单条文档导致整个 Worker 永久死锁**。
- `release(size_bytes: int)` 归还字节并 `notify_all()` 唤醒等待协程，同时提供 `async with semaphore.claim(size_bytes):` 上下文管理器防止异常泄漏配额。

### 3. Fan-out 跨多表微批的引用计数 Ack 机制

单份 `TaskEnvelope` 在 `transform` 阶段可能产生 0、1 或 N 个不同目标表的模型实例，分别进入不同表的微批缓冲。为了保证“所有衍生行均安全落库后才 `ack(envelope)`”：
1. 引入内部跟踪器 `EnvelopeTracker`（驻留于 `runtime`）：
   - `pending_count: int`：记录该 `envelope` 尚未完成落库的衍生批次/行引用数；
   - `has_unrecoverable_failure: bool`：标记是否发生未交由 `ErrorSink` 兜底的失败。
2. 执行流协同：
   - 若 `pre_validate` 过滤或 `transform` 产出 0 行且无异常：直接调用 `source.ack(envelope)`。
   - 若产出 N 行路由至多张表：每将一行（及其关联的 `EnvelopeTracker`）压入目标表微批缓冲，`pending_count += 1`；
   - 当某张表的微批（按 `batch_size` 或 `flush_interval_ms` 触发）调用 `sink.write_batch(table, rows)` 成功后，遍历该批关联的所有 `EnvelopeTracker`，将对应 `pending_count -= 1`；
   - 当某个 `EnvelopeTracker` 的 `pending_count` 归零且 `not has_unrecoverable_failure` 时，立即调用 `await source.ack(envelope)`。
   - 若某条记录在 `fetch`/`pre_validate`/`transform`/`validate` 阶段抛出 `PermanentError`（或重试耗尽的 `TransientError`）：直接调用 `await error_sink.write(...)`，若成功且尚未生成待写行，立即 `ack(envelope)`；若 `error_sink.write(...)` 自身失败，标记 `has_unrecoverable_failure = True`，绝不 `ack`。

### 4. 平滑停机状态机（`ShutdownCoordinator`）

`ShutdownCoordinator` 维护 4 个状态：`RUNNING -> DRAINING -> FLUSHING -> STOPPED`。
- `RUNNING`：正常从 `TaskSource` 拉取任务、受 `ByteSemaphore` 控制并发处理、定时刷新微批。
- 收到 `SIGTERM`/`SIGINT` 或 `stop()` 调用后转入 `DRAINING`：
  - 取消拉取循环任务（不再接收新 `TaskEnvelope`）；
  - 通过 `asyncio.wait_for(inflight_tasks_done, timeout=drain_timeout)` 等待在途任务完成并送入微批缓冲；若超时则取消卡死协程并记录警告。
- 转入 `FLUSHING`：
  - 强制刷新所有目标表的剩余微批（`sink.flush()`），触发最后一批 `EnvelopeTracker` 归零并完成 `source.ack()`；
  - 依次刷新并关闭 `audit_sink`、`error_sink`、`sink`、`resolver`、`source`。
- 转入 `STOPPED`。

## Risks / Trade-offs

- **[Risk] 微批中某表写入长期未满 `batch_size` 导致上游 Ack 延迟** → **Mitigation**: 每个目标表微批器同时绑定 `flush_interval_ms` 定时器，确保最长不超过一个刷新窗口即可落库并推进 `ack()`。
- **[Risk] 用户提供的 `transform` 同步阻塞事件循环** → **Mitigation**: `Engine` 兼容同步与异步 `transform` 函数；Change #2 将进一步把重 CPU 解析卸载至受控线程池，Change #1 先通过 `asyncio.iscoroutinefunction` 统一适配同步/异步回调。
- **[Risk] `MemorySource` 在测试中拉取过快导致事件循环饥饿** → **Mitigation**: 在异步拉取与批刷新循环中合理让出控制权（`await asyncio.sleep(0)` 或信号量等待），确保消费与刷新协程公平调度。
