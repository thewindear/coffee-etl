# payload-resolvers Specification

## Purpose

提供按 `PayloadRef.scheme` 路由的延迟按需载荷解析器，支持内联字节、本地文件、HTTP 接口与 OSS/S3 对象存储在获得字节背压预算后的按需拉取，并精确区分瞬时与永久加载失败。

## Requirements

### Requirement: 按 Scheme 自动路由的组合解析器
组合解析器 MUST 根据 `PayloadRef.scheme` 自动分发至已注册的子解析器；当遇到未注册的 `scheme` 时，MUST 抛出归属 `Stage.FETCH` 的 `PermanentError`。

#### Scenario: 路由到对应 Scheme 解析器或拒绝未知 Scheme
- **WHEN** `CompositeResolver` 分别收到 `scheme="inline"`、`scheme="http"` 与未注册的 `scheme="ftp"`
- **THEN** 前两者 MUST 分发至对应子解析器，后者 MUST 抛出 `PermanentError`

### Requirement: 内联与本地文件载荷加载
`InlineResolver` MUST 直接返回 `PayloadRef.inline_bytes`；`FileResolver` MUST 异步读取本地文件（对超过流式阈值的大文件支持返回异步分块迭代器），文件不存在时抛出 `PermanentError`。

#### Scenario: 本地文件正常读取与缺失报错
- **WHEN** `FileResolver` 解析存在的文件路径与不存在的文件路径
- **THEN** 存在的文件 MUST 返回其字节内容（或异步分块流），不存在的文件 MUST 抛出 `PermanentError`

### Requirement: HTTP 延迟加载与状态码分类
`HttpResolver` MUST 仅在 `resolve()` 被调用时发起异步 HTTP 请求；遇到 429、5xx 或网络超时 MUST 抛出 `TransientError` 触发重试，遇到其他 4xx（如 403/404）MUST 抛出 `PermanentError` 直接隔离。

#### Scenario: HTTP 503 重试与 404 永久隔离
- **WHEN** `HttpResolver` 请求远端 URL 分别返回 HTTP 503 与 HTTP 404
- **THEN** HTTP 503 MUST 抛出 `TransientError`，HTTP 404 MUST 抛出 `PermanentError`

### Requirement: OSS/S3 延迟按需下载与流式切换
`OssResolver` MUST 仅在 `resolve()` 时按需拉取对象；当对象大小超过流式阈值时返回异步字节流（`AsyncIterator[bytes]`），否则返回完整 `bytes`；对象不存在（404 / NoSuchKey）MUST 抛出 `PermanentError`，网络/服务端错误抛出 `TransientError`。

#### Scenario: OSS 大对象自动切换异步流模式
- **WHEN** `OssResolver` 解析 `size_bytes` 超过流式阈值的对象
- **THEN** 系统 MUST 返回异步字节流迭代器逐块读取，避免整文件一次性驻留内存
