# dual-mode-extract Specification

## Purpose

为 `coffee-etl` 提供双模式 HTML 与 JSON 解析提取能力，支持自动编码探测、受控线程池 C 扩展解析以防阻塞事件循环，以及面向超大文件的异步流式按路径/按标签提取以控制内存峰值。

## Requirements

### Requirement: 编码自动探测与解码兜底
系统 MUST 支持对原始字节进行编码探测与解码：优先尝试 UTF-8 严格解码，失败时自动探测 GBK / GB18030 等常见编码并安全解码；当输入完全无法解码时 MUST 抛出 `PermanentError`。

#### Scenario: GBK 编码 HTML 自动识别并正确解码
- **WHEN** 输入为包含中文的 GBK 编码 HTML 字节流且未显式声明编码
- **THEN** 系统 MUST 自动探测为兼容编码并正确还原中文文本

#### Scenario: 损坏字节流解码失败抛出永久异常
- **WHEN** 输入为无法被任何受支持编码解析的非法二进制字节且启用严格模式
- **THEN** 系统 MUST 抛出归属 `Stage.FETCH` 的 `PermanentError`

### Requirement: 受控线程池 C 扩展解析普通文档
系统 MUST 在受控有界线程池中执行普通体积 HTML 与 JSON 文档的同步解析，释放 GIL 避免阻塞 `asyncio` 事件循环，并支持 CSS 选择器文本/属性提取与嵌套 JSON 路径读取。

#### Scenario: HTML 文档非阻塞解析与 CSS 提取
- **WHEN** 异步任务提交一份数百 KB 的 HTML 字节给 HTML 解析器
- **THEN** 系统 MUST 在工作线程中完成 DOM 构建而不阻塞事件循环中的其他并发协程，并能按 CSS 选择器提取文本与属性

#### Scenario: 非法 JSON 或格式损坏抛出永久异常
- **WHEN** 提交语法损坏的 JSON 字节给 JSON 解析器
- **THEN** 系统 MUST 抛出归属 `Stage.MAP` 或 `Stage.FETCH` 的 `PermanentError`

### Requirement: 超大文件异步流式提取
系统 MUST 支持直接消费 `AsyncIterator[bytes]` 异步字节流，在不将整份文件载入内存的前提下，按行流式提取 JSONL、按路径流式提取超大 JSON 数组对象、以及按标签增量提取超大 XML/HTML 节点并及时释放已读内存。

#### Scenario: 跨块切割的 JSONL 异步流式逐行提取
- **WHEN** 异步字节流以任意分块边界（包括单行被拆成多块）推送多条 JSONL 记录
- **THEN** 流式提取器 MUST 逐条产出完整的解析对象，且对空行安全跳过

#### Scenario: 超大 JSON 数组按路径流式吐出元素
- **WHEN** 异步字节流推送包含大量元素的 JSON 文档并指定提取路径（如 `items.item`）
- **THEN** 流式提取器 MUST 随字节到达逐个产出匹配元素，而无需等待整个文档接收完毕

#### Scenario: 超大 XML/HTML 按标签流式提取并释放节点
- **WHEN** 异步字节流推送包含重复目标标签的超大 XML/HTML 文档
- **THEN** 流式提取器 MUST 在目标闭合标签到达时立即产出节点内容并清理已处理子树
