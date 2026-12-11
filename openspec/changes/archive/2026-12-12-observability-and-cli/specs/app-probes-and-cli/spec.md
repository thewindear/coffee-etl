# app-probes-and-cli Specification

## Purpose

提供 `CoffeeApp` 单入口多任务并发运行容器、轻量异步 HTTP 运维探针（`/healthz`、`/readyz`、`/metrics`）以及 `coffee-etl` 命令行启动与本地审计检索工具。

## ADDED Requirements

### Requirement: CoffeeApp 多源并发容器与全局资源协同
系统 MUST 提供 `CoffeeApp` 容器支持在同一进程内注册多条任务流水线，使各任务共享全局内存字节预算（`ByteSemaphore`）与 `PipelineStats`，并在收到停机信号时协调所有任务同步排空。

#### Scenario: 多任务共享全局内存预算并发执行
- **WHEN** 在 `CoffeeApp` 中注册多个任务并启动运行
- **THEN** 所有任务 MUST 并发执行并共用同一个全局 `ByteSemaphore` 控制内存上限，且各自统计结果汇总至共享 `PipelineStats`

#### Scenario: 通过任务名子集筛选运行
- **WHEN** 启动 `CoffeeApp` 时指定 `only` 任务名称列表
- **THEN** 容器 MUST 仅运行匹配的注册任务；若包含未注册的任务名称，MUST 立即抛出明确的校验错误

#### Scenario: 统一平滑停机排空全部运行任务
- **WHEN** `CoffeeApp` 在运行期间收到停机信号或显式停止请求
- **THEN** 容器 MUST 触发全部运行中引擎的平滑排空，等待在途任务与微批刷盘完成后统一退出

### Requirement: 轻量异步 HTTP 运维探针与指标暴露
系统 MUST 提供不依赖外部 Web 框架的轻量 HTTP 探针服务，暴露 `/healthz`、`/readyz` 与 `/metrics` 端点以支持容器编排存活/就绪检查与指标采集。

#### Scenario: 运行中与排空期探针状态码切换
- **WHEN** 探针服务处于正常运行状态并分别请求 `/healthz` 与 `/readyz`
- **THEN** 两个端点均 MUST 返回 HTTP `200`；当容器进入排空或已停止状态时，`/readyz` MUST 返回 HTTP `503` 而 `/healthz` 在进程存活期间仍返回 `200`

#### Scenario: /metrics 暴露 Prometheus 文本格式指标
- **WHEN** 客户端向探针服务发起 `GET /metrics` 请求
- **THEN** 服务 MUST 返回 `text/plain` 响应，包含运行状态及按流水线维度的 `fetched`、`clean_success`、`degraded_success`、`filtered`、`failed` 与表写入行数等标准 Prometheus 指标文本

### Requirement: coffee-etl 命令行启动与本地审计检索
系统 MUST 提供 `coffee-etl` CLI 工具，支持通过模块路径加载并运行 `CoffeeApp`（含 `--only` 与 `--workers` 多进程模式），以及检索和汇总本地 SQLite/JSONL 审计数据。

#### Scenario: CLI 加载模块并支持 --only 与 --workers 多进程运行
- **WHEN** 用户执行 `coffee-etl run <module:attr>` 并传入 `--only` 或 `--workers N`（N > 1）
- **THEN** CLI MUST 动态加载目标 `CoffeeApp` 实例，按指定参数启动单进程或 N 个独立工作进程执行，并在收到中断信号时转发停机信号等待子进程优雅退出

#### Scenario: CLI 检索与汇总本地审计记录
- **WHEN** 用户执行 `coffee-etl audit query` 或 `coffee-etl audit stats` 指定本地 SQLite 或 JSONL 路径及过滤条件
- **THEN** CLI MUST 输出匹配的审计事件明细或按流水线与严重级别聚合的统计结果
