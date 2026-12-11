# core-contracts Specification

## Purpose

定义 `coffee-etl` 引擎核心的数据契约、枚举类型、异常分类体系以及正交异步扩展协议，确保外部数据源、载荷加载器、持久化目标与审计组件能够在无反向依赖的前提下自由组合。

## Requirements

### Requirement: 任务信封与载荷引用解耦
系统 MUST 将任务调度元信息（`TaskEnvelope`）与原始数据位置指针（`PayloadRef`）分离，使排队阶段无需提前加载大体积原始字节。

#### Scenario: 创建携带远端引用指针的任务信封
- **WHEN** 上游源产出一个指向远端对象存储的任务信封（包含 `trace_id`、`raw_ref`、`PayloadRef` 及可选 `size_bytes`）
- **THEN** 系统 MUST 能在不下载原始字节的情况下传递和持有该 `TaskEnvelope`

### Requirement: 标准化 ETL 阶段与写入模式枚举
系统 MUST 定义统一的流水线阶段枚举（`Stage`：`fetch`、`pre_validate`、`clean`、`map`、`validate`、`load`）以及表级写入模式枚举（`WriteMode`：`insert`、`upsert`、`insert_ignore`、`merge_by_select`）。

#### Scenario: 枚举值序列化与校验
- **WHEN** 审计事件或表配置引用 `Stage` 或 `WriteMode` 枚举值
- **THEN** 系统 MUST 仅接受已定义枚举成员并支持字符串序列化

### Requirement: 统一审计事件索引信封
系统 MUST 定义 `AuditEvent` 契约以同时承载记录级 ETL 异常（`scope="record"`）与字段级清洗/校验问题（`scope="field"`），并包含可检索索引字段（`event_date`、`trace_id`、`raw_ref`、`pipeline`、`stage`、`scope`、`target_table`、`biz_key`、`field_name`、`severity`、`issue_code`、`raw_snippet`）。

#### Scenario: 记录字段级异常审计事件
- **WHEN** 某条数据在 `clean` 阶段触发字段告警并附带超长原始片段
- **THEN** 系统生成的 `AuditEvent` MUST 携带 `scope="field"`、`stage="clean"`、`biz_key`、`raw_ref` 及长度受限的 `raw_snippet`

#### Scenario: 记录整条处理异常审计事件
- **WHEN** 某条数据在 `fetch` 或 `load` 阶段发生记录级失败
- **THEN** 系统生成的 `AuditEvent` MUST 携带 `scope="record"`、对应 `stage`、`severity="ERROR"` 与 `field_name=None`

### Requirement: 正交异步扩展协议
系统 MUST 定义相互正交的异步协议：`TaskSource`（`fetch`、`ack`、`nack`）、`PayloadResolver`（`resolve`）、`Sink`（`write_batch`、`flush`、`close`）、`AuditSink`（`emit`、`flush`、`close`）与 `ErrorSink`（`write`、`flush`、`close`）。

#### Scenario: 自定义任务源与解析器正交组合
- **WHEN** 用户实现自定义 `TaskSource` 产出包含 `PayloadRef` 的 `TaskEnvelope` 并搭配内置或自定义 `PayloadResolver`
- **THEN** 引擎 MUST 仅通过协议方法驱动任务拉取、内容解析与结果确认，而不依赖具体适配器实现类

### Requirement: 瞬时与永久异常分类体系
系统 MUST 区分可重试的瞬时异常（`TransientError`）与不可重试的永久异常（`PermanentError`），使运行时能够做出确定的重试或隔离决策。

#### Scenario: 区分异常类型
- **WHEN** 适配器或清洗逻辑抛出 `TransientError` 或 `PermanentError`
- **THEN** 系统 MUST 能够通过异常基类精确识别错误分类（`ErrorKind`）而非依赖异常消息字符串
