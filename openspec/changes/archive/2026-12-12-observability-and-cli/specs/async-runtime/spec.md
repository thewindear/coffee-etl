# async-runtime Delta Specification

## ADDED Requirements

### Requirement: 共享背压信号量与数据质量统计器注入
系统 MUST 允许外部通过配置或构造参数向 `Engine` 注入共享的 `ByteSemaphore` 与 `PipelineStats`，使多条并发流水线能够协同控制全局内存预算并聚合数据质量指标。

#### Scenario: 多个 Engine 共享外部 ByteSemaphore 与 PipelineStats
- **WHEN** 两个 `Engine` 实例使用同一个外部 `ByteSemaphore` 和同一个 `PipelineStats` 启动运行
- **THEN** 两个引擎的内存占用 MUST 受该共享信号量统一约束，且执行结果 MUST 同时累加至该共享统计器中

### Requirement: 五阶段执行数据质量精准分类统计与成功日志采样
系统 MUST 在每条 `TaskEnvelope` 最终结算时按执行结果唯一归类更新 `PipelineStats`（无字段告警成功落库计为 `clean_success`、存在字段级 `WARNING`/`ERROR` 审计事件但成功落库计为 `degraded_success`、前置拦截或空产出计为 `filtered`、失败计为 `failed`），并支持通过 `SuccessLogMode`（`off` / `sample` / `all`）控制成功记录的审计日志输出。

#### Scenario: 1 对多 Fan-out 任务仅结算一次并正确区分无损与有损成功
- **WHEN** 一条任务在 `transform` 阶段触发字段级 `WARNING` 审计事件并拆分出 2 条记录分别写入不同表成功
- **THEN** 引擎 MUST 仅在全部衍生行结算后将 `degraded_success` 加 `1`（而非加 `2`），同时准确累加各目标表写入行数

#### Scenario: SuccessLogMode 控制成功审计事件发射
- **WHEN** `EngineConfig.success_log_mode` 分别配置为 `off`、`sample` 与 `all` 时处理成功任务
- **THEN** `off` MUST 不发射成功记录审计事件，`all` MUST 为每条成功任务发射一条记录级 `INFO` 审计事件，`sample` MUST 按配置的采样率概率发射成功审计事件
