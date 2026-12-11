# Proposal

## Why

Change #1 已打通 `coffee-etl` 的异步调度与背压底座，但业务在面对几百 KB 的多编码 HTML、复杂嵌套 JSON 或几十 MB 以上的超大流式文件时，仍缺乏非阻塞的 C 扩展解析与流式提取能力；同时，用户在编写映射代码时急需一套开箱即用的字段清洗器、`FieldContext`（空值默认值、fallback 链、越界截断与 `AuditEvent` 自动采集）来降低容错与排错成本。

## What Changes

- 新增 `extract` 层双模式解析与编码探测能力：
  - **编码探测**：基于 `charset-normalizer` 自动识别 UTF-8 / GBK / GB18030 等混合编码并兜底解码。
  - **普通文档模式**：在受控有界线程池中调用释放 GIL 的 C 扩展解析 HTML（`selectolax`）与 JSON（`orjson`），避免阻塞 `asyncio` 事件循环，并提供便捷的 CSS/路径提取封装。
  - **流式提取模式**：支持对异步字节流（`AsyncIterator[bytes]`）按行提取 JSONL、按路径流式提取超大 JSON（`ijson`）及按标签增量流式提取超大 XML/HTML（`lxml` 并及时释放已读节点）。
- 新增 `transform` 层专业清洗器与字段提取上下文：
  - **通用清洗器**：HTML 去噪与空白规范化、金额 `Decimal` 解析（去货币符号/千分位、支持“万/亿”、拦截 `NaN/Inf`）、多格式时间与秒/毫秒时间戳解析及目标时区标准化（默认 UTC）。
  - **`FieldContext`**：统一处理空值默认值、多候选 fallback 链、必填缺失抛出 `PermanentError`、数值越界与字符串超长分级策略（`clamp_and_warn` / `default_and_warn` / `error`），并自动采集 `scope="field"` 的 `AuditEvent` 与 `has_warnings` 降级标记。
- 扩展 `Engine` 运行时桥接能力：支持向 `transform` 提供（或自动收集）`FieldContext` 产生的字段级 `AuditEvent` 并刷入 `AuditSink`，同时保持向后兼容既有 2 参数 `transform(raw, envelope)` 签名。

### Non-goals（本变更明确不做）

- 不包含 MySQL / PostgreSQL SQLAlchemy 2.0 批写 `Sink`、表结构校验与二分毒丸隔离（归属 Change #3 `sql-batch-sink`）。
- 不包含 Kafka / Redis / HTTP / OSS 外部源与远端 `PayloadResolver`（归属 Change #4 `sources-and-resolvers`）。
- 不包含 `structlog` 生产日志路由、`PipelineStats` 日汇总、`CoffeeApp` 与 CLI 启动器（归属 Change #5 `observability-and-cli`）。

## Capabilities

### New Capabilities
- `dual-mode-extract`: 提供 HTML/JSON 编码自动探测、受控线程池 C 扩展文档解析（`selectolax`/`orjson`）以及异步字节流超大文件流式提取（JSONL/`ijson`/`lxml`）。
- `transform-context`: 提供通用专业数据清洗器（`Decimal` 金额、时区 `datetime`、`NaN/Inf` 拦截、HTML 去噪）、`FieldContext` 空值/fallback/越界容错及字段级 `AuditEvent` 自动采集与 `Engine` 桥接。

### Modified Capabilities
<!-- 不修改核心契约与异步底座的既有规范，Engine 审计桥接保持向后兼容 -->

## Impact

- 更新 `pyproject.toml`：引入 `selectolax`、`orjson`、`charset-normalizer` 核心/提取依赖，以及 `[stream]` 可选扩展（`ijson`、`lxml`），并在 `dev` 组中全部安装以支持完整测试。
- 新增 `src/coffee_etl/extract/` 与 `src/coffee_etl/transform/` 模块，仅单向依赖 `core`。
- 轻量扩展 `src/coffee_etl/runtime/engine.py`，支持自动注入 `FieldContext` 并回收字段级 `AuditEvent`。
