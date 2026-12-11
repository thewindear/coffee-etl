# Design

## Context

Change #1 已交付 `core` 契约与 `Engine` 5 阶段异步调度底座（见 `openspec/specs/core-contracts` 与 `openspec/specs/async-runtime`）。本设计文档说明 Change #2（`extract-and-transform`）在 `src/coffee_etl/extract/`、`src/coffee_etl/transform/` 与 `Engine` 桥接层上的技术实现方案，严格遵守 `docs/architecture.md` 定义的单向依赖约束（`extract`/`transform` 仅依赖 `core`，`runtime` 依赖 `core` 与 `transform`）。

## Goals / Non-Goals

**Goals:**
- 构建高并发友好的 HTML/JSON 解析器，将 CPU 密集的 DOM/JSON 解析卸载至有界线程池，不阻塞事件循环。
- 提供面向超大 OSS 文件的真异步流式提取器（JSONL、`ijson`、`lxml` 增量 Pull 解析）。
- 构建可组合的金额、时间、文本清洗器及 `FieldContext` 字段级容错与审计事件采集体系。
- 在保持 2 参数 `transform(raw, envelope)` 完全向后兼容的前提下，支持 3 参数 `transform(raw, envelope, ctx)` 自动注入与审计回收。

**Non-Goals:**
- 不实现基于 DSL 的声明式映射配置（v1 保持纯 Python 强类型代码）。
- 不实现数据库 Sink 或远端 OSS/Kafka 适配器。

## Decisions

### 1. 模块布局与依赖分组策略

```text
src/coffee_etl/
├── extract/
│   ├── encoding.py    # UTF-8 优先 + charset-normalizer 自动探测与解码
│   ├── executor.py    # 有界 ParseExecutor（控制并发解析线程数）
│   ├── html.py        # selectolax HTMLDocument 封装（非阻塞 parse + CSS 提取）
│   ├── json.py        # orjson JSONDocument 封装（非阻塞 parse + 路径安全取值）
│   └── stream.py      # stream_jsonl / stream_json_items (ijson) / stream_xml_elements (lxml)
└── transform/
    ├── cleaners.py    # clean_text, strip_html, parse_decimal, parse_datetime
    └── context.py     # FieldContext, OverflowPolicy, FieldIssue 采集与 AuditEvent 生成
```

**依赖管理**：
- 核心提取依赖（`selectolax >= 0.3`、`orjson >= 3.10`、`charset-normalizer >= 3.3`）放入 `[project.dependencies]` 或 `[project.optional-dependencies].extract`，`ijson >= 3.3`、`lxml >= 5.0` 放入 `[project.optional-dependencies].stream`（并在 `[dependency-groups].dev` 中全部包含，确保本地开发与 CI 全覆盖测试；流式模块内部按需延迟导入并在缺失可选包时给出明确安装提示）。

### 2. 受控线程池解析与 GIL 释放（`ParseExecutor`）

- 默认使用独立有界的 `concurrent.futures.ThreadPoolExecutor(max_workers=..., thread_name_prefix="coffee-parse")` 配合 `loop.run_in_executor(...)`，而非无限制占用全局默认线程池。
- **原因**：`selectolax`（Modest/Lexbor C 引擎）与 `orjson`（Rust serde_json）在解析几百 KB~几 MB 文档时会释放 GIL，独立有界线程池既能防止大量并发解析任务把默认线程池打满（影响 DNS/文件 IO），又能把解析并发度与 CPU 核数合理匹配。

### 3. 超大文件异步流式解析机制

- **`stream_jsonl(chunks: AsyncIterator[bytes])`**：维护增量 `bytearray` 行缓冲，按 `\n` 切分，跳过空行并用 `orjson.loads` 逐行产出；流结束时处理尾行。
- **`stream_json_items(chunks: AsyncIterator[bytes], prefix: str)`**：使用 `ijson.parse_coro` / `ijson.items_coro`（事件驱动协程推送模式），每到达一个异步字节块就 `coro.send(chunk)`，匹配到 `prefix` 的完整子对象即刻放入局部队列 `yield`，内存占用恒定 `O(单个元素大小)`。
- **`stream_xml_elements(chunks: AsyncIterator[bytes], tag: str, *, html_recover: bool = False)`**：使用 `lxml.etree.XMLPullParser(events=("end",), tag=tag, recover=html_recover)`，边 `feed(chunk)` 边通过 `read_events()` 吐出节点快照（文本/属性/子元素映射或轻量子树字符串），吐出后立即调用 `elem.clear()` 并清理前驱兄弟节点引用，防止内存随文件增大而线性增长。

### 4. `FieldContext` 设计与 `Engine` 向后兼容桥接

- **`FieldContext` 核心能力**：
  - 构造参数：`envelope: TaskEnvelope`、`pipeline: str`、`target_table: str | None = None`、`biz_key: str | None = None`、`default_tz: tzinfo = UTC`；支持 `with_record(target_table=..., biz_key=...)` 生成共享同一事件缓冲列表的子上下文（完美适配 1 对多 Fan-out 拆表时不同表/不同 `biz_key` 的字段归属）。
  - 提供方法：`req_str` / `opt_str`、`req_decimal` / `opt_decimal`、`req_int` / `opt_int`、`req_datetime` / `opt_datetime`、`opt_bool`；均支持 `default=...`、`fallbacks=[...]`、`min_val` / `max_val` / `max_len` 与 `on_overflow: Literal["clamp_and_warn", "default_and_warn", "error"]`。
  - 内部维护 `events: list[AuditEvent]` 与 `has_warnings: bool`。
- **`Engine` 桥接方案**：
  - 初始化时通过 `inspect.signature(transform)` 检查位置参数个数（或显式传入 `accepts_context`）：
    - 2 个位置参数 `transform(raw, envelope)`：保持 Change #1 原样调用，100% 向后兼容；
    - 3 个位置参数 `transform(raw, envelope, ctx)`：每次执行前创建 `FieldContext`，传入 `transform`，并在处理完成（无论成功、产出 0 行还是抛出 `PermanentError`）后，自动将 `ctx.events` 逐条 `emit` 至 `AuditSink`。

## Risks / Trade-offs

- **[Risk] `ijson` 在无 `yajl2_c` 系统库的环境下可能退化为纯 Python 后端** → **Mitigation**: `ijson` 在主流平台上预编译了自带 `yajl2_c` 的 wheel，或提供 `yajl2_cffi`/`python` 自动回退，功能完全一致；文档中说明性能差异。
- **[Risk] 非严格闭合的脏 HTML 使用 `XMLPullParser(recover=True)` 时可能出现标签嵌套偏差** → **Mitigation**: 明确文档界定：普通几百 KB HTML 优先走 `selectolax`（完整 HTML5 容错）；流式标签提取仅推荐用于结构规整的超大 XML / 重复卡片片段 HTML。
- **[Risk] `transform` 为异步生成器且接收 `ctx` 时，每 `yield` 一条都可能产生新 `AuditEvent`** → **Mitigation**: 在 `_transform_and_validate` 的 `finally` 块中统一回收 `ctx.events` 刷入 `AuditSink`，确保无论生成器完整迭代还是中途报错退出，已采集的字段级问题都不会丢失。
