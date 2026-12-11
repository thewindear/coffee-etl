# transform-context Specification

## Purpose

提供专业的数据清洗工具集与 `FieldContext` 字段级提取上下文，统一解决空值默认值、多级 fallback 链、金额与时区高精度转换、越界告警策略及字段级 `AuditEvent` 自动采集与 `Engine` 桥接。

## Requirements

### Requirement: 通用专业数据清洗器与可扩展规则
系统 MUST 提供独立可组合的清洗函数，覆盖 HTML/文本去噪与空白归一化、金额 `Decimal` 解析（支持货币符号/千分位/多语种常见单位如 `k`/`m`/`b`/`万`/`億`/`만` 并拦截 `NaN`/`Infinity`）、以及多格式时间与秒/毫秒时间戳解析并统一转换至目标时区（默认 UTC）；所有清洗规则（空白正则、货币前缀、千分位/小数点分隔符、非有限词、单位倍率、日期格式及布尔词表）MUST 支持通过可扩展配置对象进行覆盖或增量追加。

#### Scenario: 金额字符串高精度解析与 NaN 拦截
- **WHEN** 清洗器接收 `"¥1,299.50"`、`"2.5万"`、`"1.5k"` 或 `"5만"`
- **THEN** 系统 MUST 返回精确的 `Decimal` 结果，且遇到 `"NaN"` 或 `"Infinity"` 时拦截并抛出可识别异常或返回空值

#### Scenario: 通过扩展规则解析小语种与欧式格式
- **WHEN** 用户扩展清洗配置以支持欧式千分位/小数点、自定义单位（如 `"w"`/`"mio"`）、自定义货币前缀或自定义日期格式
- **THEN** 清洗器及 `FieldContext` MUST 按扩展后的规则正确解析，且不影响默认配置

#### Scenario: 混合时间格式与时间戳时区归一化
- **WHEN** 清洗器接收秒级时间戳、毫秒级时间戳或无时区日期字符串
- **THEN** 系统 MUST 正确识别并转换为带目标时区（默认 `UTC`）的 `datetime`

### Requirement: FieldContext 空值默认与 Fallback 链
系统 MUST 通过 `FieldContext` 提供统一的字段提取方法，支持为每个字段配置空值默认值、多候选值 fallback 链以及必填校验（缺失时抛出 `PermanentError`）。

#### Scenario: 空值命中多候选 fallback 链或默认值
- **WHEN** 主候选值为空（`None` 或空白字符串）且配置了 fallback 候选列表与默认值
- **THEN** `FieldContext` MUST 依次尝试 fallback 候选，全部为空时回退至默认值并记录 `severity="INFO"` 的字段级 `AuditEvent`

#### Scenario: 必填字段缺失抛出永久异常
- **WHEN** 声明为必填的字段及其所有 fallback 候选均为空
- **THEN** `FieldContext` MUST 记录 `severity="ERROR"` 的字段级 `AuditEvent` 并抛出归属 `Stage.MAP` 的 `PermanentError`

### Requirement: 数值越界与字符串超长分级策略
系统 MUST 在 `FieldContext` 中支持为数值和文本字段配置上下界/最大长度及越界处理策略（截断并告警、回退默认值并告警、或抛出 `PermanentError`）。

#### Scenario: 越界数值或超长字符串按策略截断并告警
- **WHEN** 提取到的数值超出 `max_val` 或文本超过 `max_len` 且策略为告警截断
- **THEN** `FieldContext` MUST 返回截断/钳制后的值、标记 `has_warnings=True` 并采集 `severity="WARNING"` 的字段级 `AuditEvent`

### Requirement: 可组合字段变换管道与派生字段
系统 MUST 支持在 `FieldContext` 的字段提取与通用派生方法（`derive` / `req_derive`）上串联任意可调用变换算子列表（`transforms`），并内置大小写转换、正则提取、字典映射（如 `China -> CN`）与单/多字段哈希（如 `md5`/`sha256`）等原子算子；变换链中的空值短路与异常 MUST 纳入 `FieldContext` 的 fallback 与 `AuditEvent` 审计体系。

#### Scenario: 串联内置算子与派生哈希新字段
- **WHEN** 用户在 `FieldContext` 中通过 `transforms` 串联清洗/映射/大小写算子，并使用 `derive` 传入 `hash_with("md5")` 从 `url` 派生 `url_hash`
- **THEN** 系统 MUST 按顺序执行变换管道并返回派生结果，且在中间抛异常时自动记录字段级 `AuditEvent` 并执行 fallback 兜底

### Requirement: Engine 自动桥接 FieldContext 字段级审计事件
`Engine` MUST 能够向用户的 `transform` 回调提供（或从回调中回收）`FieldContext`，并在任务处理结束时自动将收集到的字段级 `AuditEvent` 刷入 `AuditSink`，同时保持向后兼容 2 参数 `transform(raw, envelope)` 签名。

#### Scenario: 三参数 transform 自动收集字段级审计事件
- **WHEN** 用户编写 `transform(raw, envelope, ctx)` 并在内部触发了字段默认值兜底与越界告警
- **THEN** `Engine` MUST 在任务完成后自动将该 `ctx` 采集的所有 `AuditEvent` 发送至 `AuditSink`，而无需用户手动调用 `emit`
