# Coffee ETL Engine

基于 Python `asyncio` 的轻量级高并发 ETL 框架：**默认提供零调度侵入的纯 ETL 内核（`coffee_etl.etl`）**，同时支持按需组合 **独立 Worker 运行时（`coffee_etl.worker`）**。

- **纯 ETL 模式（默认核心，`from coffee_etl import ...`）**：只做 Extract / PreValidate / Transform (`FieldContext`) / Validate / 可选单次直写 `Sink` 与字段级审计，支持**零事件循环纯同步调用**（`process_sync`）与**非阻塞异步并发嵌入**（`await runner.process` / `process_many`），可直接嵌入 `coffee-scheduler-worker`、FastAPI 或普通脚本。
- **Worker 组合模式（可选 `coffee-etl[worker]`，`from coffee_etl.worker import ...`）**：`Engine` 内部组合 `PipelineRunner`，额外提供 `TaskSource` 拉取、`ByteSemaphore` 内存背压、多表微批聚合、批后 Ack、`ErrorSink` 与 `CoffeeApp` / HTTP 探针 / CLI。

---

## 安装

```bash
# 仅纯 ETL 核心（不含 typer/CLI 与重型驱动）
pip install coffee-etl

# 按需组合 Worker CLI、异步数据库、消息队列与对象存储
pip install "coffee-etl[worker,sql,oss,kafka]"
```

---

## 快速上手

### 1. 定义业务 Pipeline（纯 ETL 与 Worker 通用）

```python
from decimal import Decimal
from coffee_etl import BasePipeline, FieldContext, HTMLDocument, TableModel, TaskEnvelope


class ProductRow(TableModel):
    __table_name__ = "products"
    product_id: str
    title: str
    price: Decimal


class ProductPipeline(BasePipeline[HTMLDocument]):
    name = "product_detail"
    document_type = HTMLDocument

    def pre_validate(self, doc: HTMLDocument, envelope: TaskEnvelope) -> bool:
        return doc.css_first("h1.title") is not None

    def transform(self, doc: HTMLDocument, envelope: TaskEnvelope, ctx: FieldContext):
        pid = ctx.req_str("product_id", envelope.meta.get("product_id"))
        row_ctx = ctx.with_record(target_table="products", biz_key=pid)
        yield ProductRow(
            product_id=pid,
            title=row_ctx.opt_str("title", doc.css_first_text("h1.title"), default="") or "",
            price=row_ctx.opt_decimal("price", doc.css_first_text(".price"), default=Decimal("0"))
            or Decimal("0"),
        )
```

### 2. 模式 A：纯 ETL 同步单条调用（零事件循环）

```python
from coffee_etl import StructlogAuditSink

res = ProductPipeline().process_sync(
    "<html><body><h1 class='title'>Coffee</h1><span class='price'>19.9</span></body></html>",
    meta={"product_id": "P-100"},
    audit_sink=StructlogAuditSink(),
)
print(res.ok, res.rows_by_table["products"], res.audit_events)
```

### 3. 模式 B：嵌入外部异步调度器（如 `coffee-scheduler-worker`）

在异步任务回调中共享一个 `PipelineRunner`（复用 `ParseExecutor` 线程池、`CompositeResolver` 延迟拉取、`AuditSink` 与可选 `SqlBatchSink`），既不阻塞调度器心跳，又保持单任务原子 ACK 语义：

```python
from coffee_scheduler_worker import EmitEvent, JobError, Task, WorkerApp
from coffee_etl import (
    CompositeResolver,
    InlineResolver,
    OssResolver,
    ParseExecutor,
    PayloadRef,
    PermanentError,
    PipelineRunner,
    SqlBatchSink,
    StructlogAuditSink,
)

async def run_scheduler_etl(scheduler_url: str, token: str, db_url: str) -> None:
    resolver = CompositeResolver({"inline": InlineResolver(), "oss": OssResolver(...)})
    sql_sink = SqlBatchSink(db_url)

    async with PipelineRunner(
        ProductPipeline(),
        resolver=resolver,
        sink=sql_sink,  # 可选：传入即单次直写落库；不传则只返回 rows_by_table
        audit_sink=StructlogAuditSink(),
        parse_executor=ParseExecutor(max_workers=8),
    ) as runner:
        app = WorkerApp(base_url=scheduler_url, token=token, auto_renew=True)

        @app.task("feed.etl", capacity=8)
        async def handle(task: Task) -> EmitEvent:
            artifact = task.artifacts[0]
            ref = PayloadRef(scheme=artifact["storage"], uri=artifact["uri"])
            res = await runner.process(
                ref,
                envelope_id=task.task_id,
                trace_id=task.trace_id,
                meta=task.payload,
            )
            if res.error is not None:
                raise JobError(
                    code=getattr(res.error, "code", "ETL_ERROR"),
                    message=str(res.error),
                    retryable=not isinstance(res.error, PermanentError),
                )
            return EmitEvent("feed.cleaned", summary={"written": res.written_rows_by_table})

        await app.run()
```

### 4. 模式 C：独立 Worker 组合运行（`coffee_etl.worker`）

同一份 `ProductPipeline` 无需任何修改，即可组合为带 `TaskSource`、字节背压、多表微批与探针的独立 Worker：

```python
from coffee_etl import InlineResolver, SqlBatchSink
from coffee_etl.worker import CoffeeApp, EngineConfig

app = CoffeeApp(max_memory_bytes=64 * 1024 * 1024)
app.add(
    "product_detail",
    ProductPipeline(),
    source=my_task_source,
    resolver=InlineResolver(),
    sink=SqlBatchSink("postgresql+asyncpg://..."),
    config=EngineConfig(pipeline_name="product_detail", batch_size=500),
)
```

---

## 文档与开发

- 全局架构蓝图：[docs/architecture.md](docs/architecture.md)
- OpenSpec 规范：[openspec/specs/](openspec/specs/)
- 运行测试与检查：
  ```bash
  uv run pytest -q
  uv run ruff check
  uv run pyright
  ```

---

## Publishing to PyPI (GitHub Actions)

仓库已配置 [.github/workflows/publish-pypi.yml](.github/workflows/publish-pypi.yml)，通过 **PyPI Trusted Publishing (OIDC)** 在 `pyproject.toml` 中的版本号尚未发布时自动运行测试、构建并发布到 PyPI：

1. 前往 PyPI → **Account / Publishing**，添加 **Pending Publisher**（或项目的 Trusted Publisher）：
   - **PyPI Project Name**: `coffee-etl`
   - **Owner**: `thewindear`
   - **Repository name**: `coffee-etl`
   - **Workflow name**: `publish-pypi.yml`
   - **Environment name**: `pypi`
2. 在 GitHub 仓库 → **Settings → Environments** 新建名为 `pypi` 的 Environment。

