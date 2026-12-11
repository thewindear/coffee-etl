# Coffee ETL Engine 架构设计文档

> 本文档是 `coffee-etl` 开源项目的全局架构蓝图与 5 阶段演进路线，面向开源贡献者、使用者以及后续 OpenSpec 变更规划。

## 1. 项目定位与仓库边界

`coffee-etl` 是一个**基于 Python `asyncio` 的轻量级高并发分布式 ETL 框架/库**，专为处理**大体积 HTML/JSON**、**复杂字段清洗与容错映射**、**多表拆分落库**以及**字段级数据质量可观测性**而设计。

### 仓库边界划分

- **引擎开源仓库（`coffee-etl-engine`）**：仅包含核心运行时、协议抽象、通用清洗工具、可插拔适配器与教学示例，**不混入任何具体业务代码**。用户通过 `pip install coffee-etl[kafka,oss,pg]` 按需安装可选依赖。
- **用户业务仓库（`my-company-etl`）**：业务表模型（Pydantic v2）、具体 HTML/JSON 清洗映射代码（1 个业务场景 1 个文件）、自定义 `TaskSource` 均留在用户自己项目中。

### 运行形态

- **纯 ETL 嵌入式运行（默认核心，`from coffee_etl import ...`）**：
  - 通过 `BasePipeline` + `PipelineRunner` 提供独立的 E+T+V 纯转换能力（支持可选单次直写 `Sink`、延迟 `PayloadResolver`、`ParseExecutor` 线程池与 `AuditSink`），零 Worker/CLI 依赖。
  - **异步并发嵌入**（`await runner.process(...)` / `process_many(...)`）：可直接嵌入外部异步任务调度 SDK（如 `coffee-scheduler-worker` 的 `WorkerApp` / `KafkaEventConsumer`）或 FastAPI/异步爬虫中，绝不阻塞事件循环心跳。
  - **零事件循环同步调用**（`runner.process_sync(...)`）：支持内存 `bytes`/`str`、本地文件与同步审计，适合普通脚本或同步框架。
- **独立 Worker 组合运行（可选 extra `coffee-etl[worker]`，`from coffee_etl.worker import ...`）**：
  - `Engine` 内部组合 `PipelineRunner` 执行 1~4 阶段，自身专注 `TaskSource` 拉取、`ByteSemaphore` 内存背压、跨任务多表微批聚合、批后 Ack、`ErrorSink` 与停机排空。
  - **`CoffeeApp` 单入口多源并发**：共享全局内存预算、探针端口与平滑重启协调。
  - **轻量 CLI 启动器**：`coffee-etl run app:app [--only <task>] [--workers N]`。

---

## 2. 核心架构决策总览

### 2.1 无中心 Stateless Worker 分布式模型
- 引擎本身是无中心状态的纯 Worker 运行时，不自建 Master 调度中心。
- 横向扩展依赖外部源的分区/消费组/分片机制（如 Kafka Consumer Group、Redis Streams `XREADGROUP`、外部自研调度系统或静态分片）。

### 2.2 正交双协议：`TaskSource` 与 `PayloadResolver` 解耦
将“任务从哪来、如何 Ack”与“原始大文档存在哪、如何按需下载”彻底拆分为两个正交协议：
- **`TaskSource`**：`fetch()` 产出轻量任务信封 `TaskEnvelope(payload_ref, meta)`，提供 `ack()` / `nack()`。内置 `KafkaSource`、`RedisStreamSource`、`HttpPollSource`、`OssScanSource`，也可 30 行对接企业自研调度系统。
- **`PayloadResolver`**：根据 `PayloadRef` 按需加载原始字节流或流式迭代器。内置 `InlineResolver`、`OssResolver`、`HttpResolver`、`FileResolver`。

### 2.3 延迟拉取（Claim-Check）+ 字节级背压 + 双模式解析
- **延迟拉取与 `ByteSemaphore`**：内部队列不按“条数”而按**内存字节上限（如 64MB）**做背压控制；OSS/HTTP 大文档仅在拿到字节预算信号量准备解析的那一刻才拉取，提取完毕立即丢弃原始大对象。
- **双模式解析**：
  - **普通大文档（几百 KB ~ 几 MB）**：`selectolax`（HTML）与 `orjson`（JSON）在受控 `ThreadPoolExecutor` 中解析（C 扩展释放 GIL，避免阻塞 `asyncio` 事件循环导致 Kafka 心跳超时），配合 `charset-normalizer` 自动探测乱码编码。
  - **超大 OSS 文件（几十 MB ~ 数 GB）**：走异步字节流 + 流式提取（JSONL 按行、`ijson` 按路径、`lxml.etree.iterparse` 按标签并及时 `elem.clear()`），全程不整体载入内存。

### 2.4 内核严格 5 阶段流水线 + 渐进式用户钩子
内核严格按标准 ETL 5 阶段执行，自动记录 `AuditEvent.stage` 并做异常隔离：

```text
[1. FETCH & PARSE] -> [2. PRE_VALIDATE] -> [3. TRANSFORM] -> [4. VALIDATE] -> [5. LOAD]
  拉取 + 延迟下载        源文档准入校验       提取+清洗+映射     目标模型强校验    多表路由+微批入库
  解码 + DOM/JSON        (如拦截反爬页)       (FieldContext)     (Pydantic v2)    (WriteMode + Ack)
```

- **80% 常规场景**：用户只需定义 Pydantic v2 `TableModel` 与 1 个 `@pipeline.transform` 函数，其余阶段引擎全自动接管。
- **20% 复杂场景**：可按需挂载可选 `@pipeline.pre_validate`（在解析或映射前短路拦截反爬页/空包）或 Pydantic `@model_validator`（跨字段业务校验）。

### 2.5 `FieldContext` 清洗映射与 1 对多 Fan-out 路由
- **`FieldContext`**：统一封装空值默认值、fallback 链、类型强转、金额 `Decimal`（防 `float` 精度丢失）、带时区 `datetime`、`NaN/Inf` 拦截与截断越界告警，并自动采集字段级 `AuditEvent`。
- **1 对 0/1/N 多表路由（Fan-out）**：`transform` 支持返回单个模型、模型列表或生成器 `yield`（如 1 份商品详情页拆出 `Product` + 多个 `Sku` + 多个 `Comment`），引擎按模型类型自动路由至对应目标表微批缓冲，且共享同一 `trace_id` 与 `raw_ref`。

### 2.6 可靠性、幂等性与持久化层
- **At-Least-Once + 批后统一 Ack**：仅当任务产出的全部记录落库成功、被主动过滤、或交由可插拔 `ErrorSink` 妥善处理后，引擎才调用 `source.ack()`。`KafkaSource` 强制 `enable_auto_commit=False`，并在内部维护**分区连续水位跟踪器（Contiguous Offset Tracker）**，防止高并发乱序完成导致丢数据。
- **SQLAlchemy 2.0 Async Core + 微批写入**：底层使用 `asyncpg`（PostgreSQL）与 `asyncmy` / `aiomysql`（MySQL），按条数/超时双触发微批聚合；不自动修改 DDL，支持启动期表结构字段校验。
- **防自增暴增与乱序覆盖**：支持表级 `WriteMode`（`insert` / `upsert` / `insert_ignore` / `merge_by_select` 先批查后拆分 INSERT/UPDATE 避免自增 ID 空洞暴增）及可选 `version_field` 防旧数据覆盖新数据。
- **微批二分毒丸隔离与熔断**：批量写入遇到数据类报错时自动二分降级（Batch Bisect）精准隔离单条坏数据送入 `ErrorSink`；瞬时故障（网络抖动、死锁、429/503）指数退避重试，下游宕机触发熔断暂停拉取。

### 2.7 双通道可观测性与数据质量统计
- **`structlog` 双分流**：`log_type="system"`（Worker 启停、连接池、Rebalance、平滑重启）与 `log_type="audit"`（统一 `AuditEvent`）分离，内置配置密钥遮蔽与 `raw_snippet` 长度截断/PII 脱敏。
- **统一 `AuditEvent` 索引信封**：同时承载记录级 ETL 异常（`scope="record"`）与字段级清洗/校验问题（`scope="field"`），固定携带 `event_date`、`trace_id`、`raw_ref`、`pipeline`、`stage`、`target_table`、`biz_key`、`field_name`、`severity`、`issue_code`、`raw_snippet`。
- **三档可插拔 `AuditSink`**：
  1. `StructlogAuditSink`（默认，零额外 DB 压力，直连 ELK / Loki / SLS / ClickHouse）；
  2. 本地按天 JSONL / SQLite 文件 + CLI 检索；
  3. 带采样限流与 TTL 护栏的 MySQL/PG 审计表（中小项目可选）。
- **`PipelineStats` 数据质量日汇总**：按 `pipeline + event_date` 实时聚合 `fetched`、`clean_success`、`degraded_success`（有损成功：触发空值兜底/截断）、`filtered`、`failed` 与各表写入行数；支持 `success_log_mode`（`off` / `sample` / `all`）。

### 2.8 平滑重启、探针与工程基线
- **平滑重启**：捕获 `SIGTERM`/`SIGINT` 触发标准排空协议（停止拉取 -> 排空在途任务，带超时保护 -> 微批刷盘 -> 提交最终 Ack -> 关闭连接池）。
- **运维探针**：可选轻量 HTTP 探针端点 `/healthz`、`/readyz`、`/metrics`。
- **工程基线**：Python `>= 3.11` + `uv` + `src/` 布局 + `ruff` + `pyright` + `pytest-asyncio`；内置零中间件纯内存测试替身（`MemorySource` / `MemorySink` / `MemoryAuditSink` / `MemoryErrorSink`）。

---

## 3. 分层目录结构与依赖约束

目录职责单一，依赖方向严格单向：**`worker` -> `etl` -> `extract`/`transform`/`observability` -> `core`**，**`adapters` 仅依赖 `core`（及 `observability`）协议**，禁止反向依赖；顶层 `from coffee_etl import ...` 仅导出纯 ETL 资产，Worker 资产需显式从 `coffee_etl.worker` 导入：

```text
src/coffee_etl/
├── core/                  # 零重依赖：核心数据契约、枚举、协议接口、ByteSemaphore、异常分类
│   ├── contracts.py       # TaskEnvelope, PayloadRef, Stage, AuditEvent, WriteMode, ErrorKind
│   ├── protocols.py       # TaskSource, PayloadResolver, Sink, AuditSink, ErrorSink
│   ├── exceptions.py      # TransientError, PermanentError, CircuitOpenError
│   └── backpressure.py    # ByteSemaphore（字节级背压控制器）
├── extract/               # HTML/JSON 双模式解析、编码探测与 ParseExecutor 线程池
├── transform/             # FieldContext、内置清洗器、Pydantic v2 TableModel
├── etl/                   # 纯 ETL 编排层（默认核心）：BasePipeline 与 PipelineRunner（异步/同步）
│   ├── pipeline.py        # BasePipeline 声明式业务模板（纯 ETL 与 Worker 通用）
│   └── runner.py          # PipelineRunner（1~4 阶段 + 可选直写 Sink + ProcessResult）
├── adapters/              # 可插拔外部适配器（按 extras 可选安装）
│   ├── sources/           # kafka, redis_stream, http, oss_scan, push
│   ├── resolvers/         # inline, oss, http, file, composite
│   ├── sinks/             # sql_batch (MySQL/PG + WriteMode + Bisect), circuit_breaker
│   └── audit/             # structlog_sink, local_jsonl, local_sqlite, db_guarded
├── worker/                # 可选 Worker 运行时（pip install coffee-etl[worker]）
│   ├── engine.py          # Engine（组合 PipelineRunner，负责 Source/微批/Ack/ErrorSink）
│   ├── shutdown.py        # SIGTERM/SIGINT 排空停机协调器
│   ├── app.py             # CoffeeApp 多源容器
│   ├── health.py          # /healthz, /readyz, /metrics 探针
│   └── cli.py             # coffee-etl run / audit query CLI（typer）
├── observability/         # structlog 双分流、密钥/PII 脱敏、PipelineStats 汇总
└── testing/               # 零中间件内存测试替身（MemorySource/Resolver/Sink/AuditSink/ErrorSink）
```

### 核心复用原子库清单

| 能力域 | 选型库 | 用途说明 |
| :--- | :--- | :--- |
| HTML / XML 解析 | `selectolax`、`lxml`、`charset-normalizer` | C/Cython 高速解析、超大文件 `iterparse`、乱码自动探测 |
| JSON 解析 | `orjson`、`ijson` | 极速解析（释放 GIL）与超大 JSON 路径流式提取 |
| 模型与强类型校验 | `pydantic` v2 | 目标表结构定义、类型转换与校验 |
| 异步数据库 | `SQLAlchemy >= 2.0` (Async Core)、`asyncpg`、`asyncmy` | 高吞吐微批写入与连接池 |
| 数据源客户端 | `aiokafka`、`redis.asyncio`、`httpx`、`aioboto3`/`obstore` | 异步流/接口/对象存储访问（均为可选 extras） |
| 日志、指标与 CLI | `structlog`、`prometheus-client`、`typer`、`uvloop`（可选） | 结构化分流日志、指标暴露、CLI 启动器 |

---

## 4. 五阶段 OpenSpec 演进路线图

项目按“可独立运行、可独立测试”的 5 个垂直里程碑依次推进，每个 Change 完成并 `archive` 后再启动下一个：

1. **`bootstrap-core-runtime`**：`uv` 工程脚手架、`core` 契约与协议、`ByteSemaphore`、5 阶段异步 `Engine`、1 对多 Fan-out 路由与引用计数批后 Ack、瞬时/永久异常分类重试、`SIGTERM` 平滑排空、纯内存测试套件。
2. **`extract-and-transform`**：HTML/JSON 双模式提取（线程池解析 + 流式提取 + 乱码探测）、Pydantic v2 `TableModel`、`FieldContext`（空值/fallback/金额/时间/`NaN` 拦截/字段级 `AuditEvent` 自动采集）。
3. **`sql-batch-sink`**：SQLAlchemy 2.0 Async Core + `asyncpg`/`asyncmy`、条数/超时双触发微批、启动期表校验、4 种 `WriteMode`、`version_field` 防旧覆盖新、微批二分毒丸隔离、下游熔断。
4. **`sources-and-resolvers`**：`KafkaSource`（分区连续水位跟踪器）、`RedisStreamSource`、`HttpPollSource`、`OssScanSource` + `CheckpointStore`、`PayloadResolver`（Inline/OSS/HTTP/File 延迟拉取）。
5. **`observability-and-cli`**：`structlog` 双分流与脱敏、三档 `AuditSink`、`PipelineStats` 数据质量日汇总与 `success_log_mode`、`CoffeeApp` 多源并发 + `coffee-etl run [--only] [--workers]` + `/healthz`/`/readyz`/`/metrics`。
