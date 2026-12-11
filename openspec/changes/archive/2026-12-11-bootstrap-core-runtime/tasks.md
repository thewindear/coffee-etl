# Tasks

## 1. 工程脚手架与工具链初始化

- [x] 1.1 创建 `pyproject.toml`（Python `>=3.11`、`uv` 构建配置、`pydantic >= 2.0` 核心依赖，以及 `pytest`、`pytest-asyncio`、`ruff`、`pyright` 开发依赖）并创建 `src/coffee_etl/{core,runtime,testing}/__init__.py` 与 `tests/` 目录结构；运行 `uv sync` 验证环境依赖安装成功。
- [x] 1.2 在 `pyproject.toml` 中配置 `ruff`（代码风格与 import 排序）及 `pyright`（严格类型检查）规则，运行 `uv run ruff check .` 与 `uv run pyright` 验证空骨架检查通过。

## 2. Core 契约、异常与协议层

- [x] 2.1 实现 `src/coffee_etl/core/contracts.py`（`PayloadRef`、`TaskEnvelope`、`Stage`、`WriteMode`、`ErrorKind`、`AuditEvent` 含 `raw_snippet` 截断规则），并编写 `tests/core/test_contracts.py` 覆盖模型校验与枚举序列化，运行 `uv run pytest tests/core/test_contracts.py` 验证通过。
- [x] 2.2 实现 `src/coffee_etl/core/exceptions.py`（`CoffeeETLError`、`TransientError`、`PermanentError`）与 `src/coffee_etl/core/protocols.py`（`TaskSource`、`PayloadResolver`、`Sink`、`AuditSink`、`ErrorSink`），运行 `uv run pyright src/coffee_etl/core` 验证无类型错误。
- [x] 2.3 实现 `src/coffee_etl/core/backpressure.py`（`ByteSemaphore` 含 `claim()` 上下文管理器与超大单条独占放行防死锁逻辑），并编写 `tests/core/test_backpressure.py` 验证字节预算阻塞、释放唤醒与超大单条不死锁，运行 `uv run pytest tests/core/test_backpressure.py` 验证通过。

## 3. 零中间件内存测试替身套件

- [x] 3.1 实现 `src/coffee_etl/testing/memory.py`（`MemorySource`、`MemoryResolver`、`MemorySink`、`MemoryAuditSink`、`MemoryErrorSink`），支持记录 `acked` / `nacked`、`written_batches`、`events` 与 `errors`，并编写 `tests/testing/test_memory_doubles.py` 验证各替身协议兼容性，运行 `uv run pytest tests/testing/test_memory_doubles.py` 验证通过。

## 4. 异步运行时编排与平滑停机

- [x] 4.1 实现 `src/coffee_etl/runtime/shutdown.py`（`ShutdownCoordinator`：`RUNNING -> DRAINING -> FLUSHING -> STOPPED` 状态机、`SIGTERM`/`SIGINT` 绑定与 `drain_timeout` 超时保护），并编写 `tests/runtime/test_shutdown.py` 验证正常排空与超时保护，运行 `uv run pytest tests/runtime/test_shutdown.py` 验证通过。
- [x] 4.2 实现 `src/coffee_etl/runtime/engine.py`（5 阶段执行流、`pre_validate` 短路钩子、1 对 0/1/N 多表 Fan-out 微批路由、条数/超时双触发刷盘、`EnvelopeTracker` 跨表引用计数批后 `ack()`、瞬时指数退避重试与永久异常路由至 `ErrorSink`），并编写 `tests/runtime/test_engine.py` 覆盖正常多表 Fan-out、0 行产出 Ack、瞬时重试恢复、永久异常隔离与 `ErrorSink` 失败不 Ack，运行 `uv run pytest tests/runtime/test_engine.py` 验证通过。

## 5. 全链路集成校验

- [x] 5.1 编写 `tests/integration/test_e2e_memory_pipeline.py` 端到端集成测试（混合正常多表数据、反爬拦截过滤数据、瞬时故障重试数据、永久异常毒丸数据与并发停止信号排空），运行 `uv run pytest`、`uv run ruff check .` 与 `uv run pyright` 验证全部通过且零告警。

## Workflow follow-up

- 本变更全部任务完成后，运行 `openspec verify bootstrap-core-runtime` 并执行 `openspec archive bootstrap-core-runtime` 将 `core-contracts` 与 `async-runtime` 归档至主 specs，随后再开启 Change #2 `extract-and-transform`。
