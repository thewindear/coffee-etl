# Tasks

## 1. 提取与清洗依赖配置

- [x] 1.1 更新 `pyproject.toml` 引入 `selectolax`、`orjson`、`charset-normalizer` 核心提取依赖，以及 `[project.optional-dependencies].stream`（`ijson`、`lxml`）并在 `dev` 组中全部安装；创建 `src/coffee_etl/{extract,transform}/__init__.py`，运行 `uv sync` 验证全部依赖安装成功。

## 2. Extract 双模式解析与流式提取

- [x] 2.1 实现 `src/coffee_etl/extract/encoding.py`（UTF-8 优先与 `charset-normalizer` 自动探测解码）及 `src/coffee_etl/extract/executor.py`（有界 `ParseExecutor`），并编写 `tests/extract/test_encoding_and_executor.py` 验证 GBK/UTF-8 探测、损坏字节抛 `PermanentError` 及线程池不阻塞并发协程，运行 `uv run pytest tests/extract/test_encoding_and_executor.py` 验证通过。
- [x] 2.2 实现 `src/coffee_etl/extract/html.py`（`HTMLDocument` 基于 `selectolax` 的非阻塞解析与 CSS 文本/属性提取）及 `src/coffee_etl/extract/json.py`（`JSONDocument` 基于 `orjson` 的非阻塞解析与点路径安全读取），并编写 `tests/extract/test_documents.py` 验证正常解析、损坏输入抛 `PermanentError` 与便捷提取方法，运行 `uv run pytest tests/extract/test_documents.py` 验证通过。
- [x] 2.3 实现 `src/coffee_etl/extract/stream.py`（`stream_jsonl`、`stream_json_items` 基于 `ijson` 协程推送、`stream_xml_elements` 基于 `lxml` Pull 解析并及时清理节点），并编写 `tests/extract/test_stream.py` 验证任意分块边界下的 JSONL、JSON 路径与 XML/HTML 流式逐条产出，运行 `uv run pytest tests/extract/test_stream.py` 验证通过。

## 3. Transform 通用清洗器与 FieldContext

- [x] 3.1 实现 `src/coffee_etl/transform/cleaners.py`（`clean_text`、`strip_html`、`parse_decimal` 含货币符号/千分位/万亿单位/`NaN` 拦截、`parse_datetime` 含多格式与秒/毫秒时间戳及目标时区转换），并编写 `tests/transform/test_cleaners.py` 验证高精度金额、时区统一与边界异常输入，运行 `uv run pytest tests/transform/test_cleaners.py` 验证通过。
- [x] 3.2 实现 `src/coffee_etl/transform/context.py`（`FieldContext` 含 `req_*`/`opt_*` 提取、多候选 fallback 链、默认值兜底、上下界/长度越界分级策略、`with_record()` 多表子上下文与字段级 `AuditEvent` 自动采集），并编写 `tests/transform/test_field_context.py` 验证所有容错策略、必填报错与 `AuditEvent` 生成，运行 `uv run pytest tests/transform/test_field_context.py` 验证通过。
- [x] 3.3 将 `cleaners.py` 的空白正则、货币前缀、千分位/小数点、非有限词、多语种单位倍率、日期格式与布尔词表抽离为可扩展 `CleanerProfile` 并透传至 `FieldContext` 与 `EngineConfig`，补充多语种与欧式格式单测，运行 `uv run pytest tests/transform/` 验证通过。
- [x] 3.4 新增原子变换算子 `src/coffee_etl/transform/ops.py`（`to_lower`/`to_upper`/`to_title`/`regex_extract`/`map_values`/`hash_with`/`compose`）并重构 `FieldContext` 支持统一 `transforms` 管道与 `derive`/`req_derive` 派生入口，补充 `tests/transform/test_ops_and_derive.py` 验证通过。

## 4. Engine 审计桥接与端到端集成验证

- [x] 4.1 扩展 `src/coffee_etl/runtime/engine.py` 支持 3 参数 `transform(raw, envelope, ctx)` 自动注入 `FieldContext` 并在任务结束时回收 `ctx.events` 刷入 `AuditSink`（保持 2 参数向后兼容），在 `src/coffee_etl/__init__.py` 导出新增公共 API，并编写 `tests/runtime/test_engine_transform_context.py` 验证字段级审计事件自动落入 `MemoryAuditSink`，运行 `uv run pytest tests/runtime/test_engine_transform_context.py` 验证通过。
- [x] 4.2 编写 `tests/integration/test_e2e_dirty_html_json.py` 端到端集成测试（喂入 GBK 脏 HTML、嵌套价格/时间 JSON 与多表 Fan-out 拆表），运行 `uv run pytest`、`uv run ruff check .` 与 `uv run pyright` 验证全部通过且零告警。
- [x] 4.3 实现 `src/coffee_etl/runtime/pipeline.py`（`BasePipeline[DocT]` 统一文档解析、`pre_validate`、`transform(doc, env, ctx)`、`post_validate` 与 `build_engine()` 组装范式），补充 `tests/runtime/test_pipeline.py` 验证通过。
- [x] 4.4 为 `BasePipeline` 补齐 `run_sample()` 与 `SampleRunResult` 一行本地样本测试封装，补充单元测试并验证通过。

## Workflow follow-up

- 本变更全部任务完成后，运行 `openspec verify extract-and-transform` 并执行 `openspec archive extract-and-transform` 将 `dual-mode-extract` 与 `transform-context` 归档至主 specs，随后再开启 Change #3 `sql-batch-sink`。
