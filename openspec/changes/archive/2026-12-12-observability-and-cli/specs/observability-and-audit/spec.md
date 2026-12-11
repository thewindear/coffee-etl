# observability-and-audit Specification

## Purpose

提供基于 `structlog` 的系统/审计双分流日志、配置密钥与 PII 脱敏护栏、按流水线与日期聚合的 `PipelineStats` 数据质量日汇总，以及三档可插拔 `AuditSink` 持久化适配器。

## ADDED Requirements

### Requirement: structlog 双分流日志配置
系统 MUST 提供结构化日志配置能力，将运行时系统事件（`log_type="system"`）与数据审计事件（`log_type="audit"`）严格区分输出，并支持 JSON 与控制台渲染格式切换。

#### Scenario: 系统日志与审计日志携带独立类型标识
- **WHEN** 系统分别记录一条运行生命周期日志与一条审计事件日志
- **THEN** 系统日志输出 MUST 携带 `log_type="system"`，审计日志输出 MUST 携带 `log_type="audit"`，且两者均包含标准时间戳与日志级别字段

### Requirement: 密钥与 URL 凭据遮蔽及 PII 脱敏
系统 MUST 在日志渲染与审计事件脱敏阶段自动遮蔽敏感配置键及 URL/DSN 凭据，并对 `raw_snippet` 中的常见个人敏感信息（手机号、邮箱、身份证号及自定义正则）进行脱敏替换。

#### Scenario: 配置密钥与 DSN 凭据自动遮蔽
- **WHEN** 日志事件包含 `password`、`token`、`secret`、`api_key` 等敏感键或形如 `postgresql+asyncpg://user:pass@host/db` 的连接串
- **THEN** 输出结果 MUST 将敏感键值与连接串密码部分替换为脱敏占位符，禁止明文落盘

#### Scenario: raw_snippet 中的 PII 数据自动脱敏
- **WHEN** 审计事件的 `raw_snippet` 包含手机号、电子邮箱或身份证号等 PII 文本
- **THEN** 脱敏处理器 MUST 将其替换为掩码形式后再输出或持久化

### Requirement: PipelineStats 数据质量日汇总
系统 MUST 提供按 `(pipeline, event_date)` 维度实时聚合数据质量指标的统计器，准确记录 `fetched`、`clean_success`、`degraded_success`、`filtered`、`failed` 及各目标表写入行数，并支持不可变快照导出。

#### Scenario: 多流水线多日期独立汇总与快照导出
- **WHEN** 两条不同流水线或跨日期的任务分别完成无损成功、有损成功、过滤与失败结算
- **THEN** 统计器 MUST 按 `(pipeline, event_date)` 隔离累计各状态计数与分表写入行数，并能导出只读统计快照

### Requirement: 三档可插拔 AuditSink 持久化适配器
系统 MUST 提供三档可插拔 `AuditSink` 实现，分别覆盖零 DB 压力结构化日志流、本地文件/SQLite 轻量存储与受护栏保护的关系型数据库审计表。

#### Scenario: StructlogAuditSink 输出脱敏审计流
- **WHEN** 通过 `StructlogAuditSink` 发送一条包含敏感片段的 `AuditEvent`
- **THEN** 适配器 MUST 执行脱敏处理并以 `log_type="audit"` 写入结构化日志，不依赖任何外部数据库

#### Scenario: LocalJsonlAuditSink 按天滚动写入与检索
- **WHEN** 向 `LocalJsonlAuditSink` 写入不同 `event_date` 的多条 `AuditEvent` 并执行 `flush()`
- **THEN** 适配器 MUST 按日期生成独立的 `.jsonl` 文件并持久化标准 JSON 行记录

#### Scenario: LocalSqliteAuditSink 非阻塞写入与多维查询
- **WHEN** 向 `LocalSqliteAuditSink` 写入多条审计事件并按 `event_date`、`pipeline`、`severity`、`issue_code` 或 `trace_id` 发起查询
- **THEN** 适配器 MUST 以不阻塞事件循环的方式持久化数据并准确返回匹配的审计记录与聚合计数

#### Scenario: DbGuardedAuditSink 速率限流、采样与 TTL 清理护栏
- **WHEN** `DbGuardedAuditSink` 在高频审计事件注入时超出令牌桶限流阈值或配置了采样率，且调用 `purge_expired()`
- **THEN** 适配器 MUST 丢弃超限或未命中采样的事件以保护数据库写入压力，按微批写入已接收事件，并在 `purge_expired()` 时清理超过保留天数的历史记录
