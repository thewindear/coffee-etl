# Spec Delta

## Purpose

提供基于 Python `asyncio` 的高并发核心运行时，涵盖字节级背压控制、5 阶段流水线编排、1 对多 Fan-out 路由与批后统一 Ack 协同、异常分级处理、平滑停机排空及零中间件内存测试替身。

## ADDED Requirements

### Requirement: 字节级背压控制
系统 MUST 通过 `ByteSemaphore` 按内存字节预算而非消息条数限制并发在途任务总量，并在单条文档体积超过总预算时避免永久死锁。

#### Scenario: 并发总字节超限时阻塞背压
- **WHEN** 当前已占用字节加上新任务申请字节超过 `max_bytes` 预算
- **THEN** 新任务的获取请求 MUST 异步阻塞，直到已完成的在途任务释放字节预算

#### Scenario: 超大单条任务不发生死锁
- **WHEN** 空闲状态下某单条任务申请的 `size_bytes` 大于 `ByteSemaphore` 的 `max_bytes`
- **THEN** 系统 MUST 允许该单条任务在独占状态下通过并执行，并在完成后归还全部预算

### Requirement: 内核五阶段流水线执行与前置准入钩子
系统 MUST 严格按 `fetch` -> `pre_validate` -> `transform` -> `validate` -> `load` 顺序执行每条任务，并支持可选的 `pre_validate` 准入钩子在映射前短路过滤无效文档。

#### Scenario: 前置准入钩子短路拦截无效文档
- **WHEN** 用户注册的 `pre_validate` 钩子判定某份文档无效并返回拒绝结果
- **THEN** 引擎 MUST 跳过后续 `transform` 与 `load` 阶段，直接将其计为已过滤并确认该任务

### Requirement: 一对多 Fan-out 路由与批后引用计数 Ack
系统 MUST 支持单条源任务在 `transform` 阶段产出 0、1 或 N 个多表模型实例，按目标表自动路由攒批，并仅在该任务的所有衍生行均落库或交由 `ErrorSink` 处理后才向 `TaskSource` 提交 `ack()`。

#### Scenario: 单个任务拆出多表记录后全部落库才 Ack
- **WHEN** 一条源任务产出 1 条主表记录和 2 条子表记录并分别进入不同表的微批缓冲
- **THEN** 引擎 MUST 等待主表与子表微批全部写入成功后，才调用一次 `source.ack(envelope)`

#### Scenario: 任务产出零条记录时直接 Ack
- **WHEN** 一条源任务经 `transform` 后产出 0 条记录且无异常
- **THEN** 引擎 MUST 在流程结束时调用 `source.ack(envelope)`，避免消息积压

### Requirement: 瞬时故障重试与永久异常隔离
系统 MUST 对 `TransientError` 执行带上限的指数退避重试；对 `PermanentError`（以及重试耗尽的故障）立即停止当前处理路径，将记录交由 `ErrorSink` 并产出记录级 `AuditEvent`。

#### Scenario: 瞬时异常重试后恢复成功
- **WHEN** 载荷加载或处理阶段抛出 `TransientError` 并在第 2 次重试时成功
- **THEN** 任务 MUST 继续完成后续映射与落库，且不进入 `ErrorSink`

#### Scenario: 永久异常隔离并释放源端消费进度
- **WHEN** 某条任务在转换或校验阶段抛出 `PermanentError`
- **THEN** 系统 MUST 将其写入 `ErrorSink`、记录 `severity="ERROR"` 的 `AuditEvent`，并在 `ErrorSink` 写入成功后调用 `source.ack(envelope)`

#### Scenario: ErrorSink 写入失败时不提交 Ack
- **WHEN** 永久异常任务写入 `ErrorSink` 本身失败
- **THEN** 系统 MUST 禁止调用 `source.ack(envelope)`，保留源端重放机会

### Requirement: 信号驱动的平滑重启排空
系统 MUST 在收到 `SIGTERM` 或 `SIGINT`（或显式停止请求）时执行标准排空协议：停止从 `TaskSource` 拉取新任务 -> 等待在途任务完成（受 `drain_timeout` 约束）-> 刷盘所有未满微批 -> 提交最终 Ack -> 关闭资源。

#### Scenario: 收到停止信号后在途任务完整落库再退出
- **WHEN** 引擎正在处理在途任务且微批缓冲仍有待写记录时收到停止信号
- **THEN** 引擎 MUST 不再拉取新任务，等待在途任务处理完毕并刷新微批写入及 Ack 后优雅退出

#### Scenario: 排空超时强制保护退出
- **WHEN** 排空等待时间超过配置的 `drain_timeout` 仍有卡死任务未完成
- **THEN** 引擎 MUST 中止剩余等待、尽力刷新已就绪批次并记录超时告警后退出

### Requirement: 零中间件内存测试替身套件
系统 MUST 在 `testing` 模块提供 `MemorySource`、`MemoryResolver`、`MemorySink`、`MemoryAuditSink` 与 `MemoryErrorSink`，使业务方与引擎自身无需外部中间件即可完成端到端异步测试。

#### Scenario: 纯内存跑通完整异步 ETL 闭环
- **WHEN** 测试代码使用内存源、内存解析器与内存 Sink 组装引擎并注入正常与异常混合样本
- **THEN** 测试 MUST 能在无网络与无数据库环境下验证多表写入结果、Ack 列表、审计事件与错误记录
