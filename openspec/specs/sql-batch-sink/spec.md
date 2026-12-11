# sql-batch-sink Specification

## Purpose

提供基于异步 SQLAlchemy Core 的关系型数据库微批持久化能力，支持 MySQL 与 PostgreSQL 的多种写入策略（含防自增暴增的先查后写与防乱序覆盖的版本保护）、启动期表校验、微批二分毒丸隔离及下游故障熔断。

## Requirements

### Requirement: 声明式表级写入策略配置
系统 MUST 允许用户在目标模型或 Sink 配置中声明每张表的写入模式（`WriteMode`）、冲突键（`conflict_keys`）、可选版本字段（`version_field`）与更新字段白名单，未显式配置时默认使用 `insert`。

#### Scenario: 从模型元数据自动解析表写入策略
- **WHEN** 用户在目标模型上声明 `write_mode="upsert"` 与 `conflict_keys=("biz_id",)`
- **THEN** 持久化适配器 MUST 自动按该策略执行批量写入，无需在多处重复配置

### Requirement: 四种写入模式与乱序防旧覆盖新
系统 MUST 支持 `insert`、`upsert`、`insert_ignore` 与 `merge_by_select` 四种写入模式；当配置 `version_field` 时，更新操作 MUST 仅在新记录版本号大于等于库中已有版本号时才覆盖。

#### Scenario: merge_by_select 拆分新增与更新避免自增空洞
- **WHEN** 使用 `merge_by_select` 写入包含已存在记录与新记录的批次
- **THEN** 系统 MUST 先批量查询冲突键，仅对新记录执行 `INSERT`、对已存在记录执行 `UPDATE`，不触发无意义的冲突自增分配

#### Scenario: 旧版本数据不覆盖新版本数据
- **WHEN** 配置了 `version_field` 且到达的记录版本号小于数据库中已存版本号
- **THEN** 系统 MUST 保留数据库中的新版本记录，不被旧数据覆盖

### Requirement: 启动期只读表结构校验
系统 MUST 提供启动期表结构校验能力，反射检查目标表及模型字段对应的数据库列是否存在；严禁自动执行建表或改表 DDL，缺失表或缺失列时 MUST 抛出 `PermanentError`。

#### Scenario: 目标表或必需列缺失时启动校验失败
- **WHEN** 启动校验发现目标数据库缺少目标表或模型声明的某个字段列
- **THEN** 系统 MUST 抛出明确指出表名与缺失列名的 `PermanentError` 且不修改数据库结构

### Requirement: 微批二分毒丸隔离
当批量写入因单条或多条数据自身原因（如约束冲突、字段超长、类型非法）抛出永久异常且批次大于 1 条时，系统 MUST 自动触发二分降级拆分重试，使正常记录顺利落库，并精准定位和抛出失败的坏记录。

#### Scenario: 五百条批次混入一条坏数据时精准隔离
- **WHEN** 一批包含正常记录与 1 条违反约束的坏记录一起写入时首次失败
- **THEN** 系统 MUST 通过二分拆分将所有正常记录成功写入数据库，仅对无法写入的坏记录抛出永久异常

### Requirement: 下游数据库故障熔断器
系统 MUST 内置熔断器以应对下游数据库宕机或连续连接失败：当连续瞬时失败达到阈值时熔断器进入 `OPEN` 状态快速拒绝写入并抛出可重试异常；经过冷却时间后进入 `HALF_OPEN` 探测，探测成功即恢复 `CLOSED`。

#### Scenario: 数据库连续不可用触发熔断与冷却后自动恢复
- **WHEN** 下游数据库连续发生超过阈值的连接/超时故障
- **THEN** 熔断器 MUST 立即打开并在冷却期内阻断后续写入请求，冷却结束后放行单次探测并在成功后恢复正常写入
