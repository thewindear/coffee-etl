# Tasks

## 1. 源与加载器依赖配置

- [x] 1.1 更新 `pyproject.toml` 新增可选扩展 `[kafka]`、`[redis]`、`[http]`、`[oss]`、`[sources]`，并在 `dev` 组安装 `httpx>=0.27`；创建 `src/coffee_etl/adapters/{sources,resolvers}/__init__.py` 与 `tests/adapters/{sources,resolvers}/__init__.py`，运行 `uv sync` 验证依赖安装成功。

## 2. TaskSource 通用基础与嵌入式 PushSource

- [x] 2.1 实现 `src/coffee_etl/adapters/sources/offset_tracker.py`（`PartitionOffsetTracker` 乱序连续水位推进）、`src/coffee_etl/adapters/sources/checkpoint.py`（`CheckpointStore` 协议、`MemoryCheckpointStore`、`FileCheckpointStore`）与 `src/coffee_etl/adapters/sources/push.py`（`PushSource` 有界背压队列 + `on_ack`/`on_nack` 回调），并编写 `tests/adapters/sources/test_offset_checkpoint_push.py` 验证通过。

## 3. Kafka / Redis / HTTP / OSS 任务源适配器

- [x] 3.1 实现 `src/coffee_etl/adapters/sources/kafka.py`（`KafkaSource` 关闭自动提交并集成 `PartitionOffsetTracker`）与 `src/coffee_etl/adapters/sources/redis_stream.py`（`RedisStreamSource` `XREADGROUP` + `XACK`），并编写 `tests/adapters/sources/test_kafka_and_redis_sources.py` 通过协议级 Fake 客户端验证乱序确认不丢消息与正常 `XACK`。
- [x] 3.2 实现 `src/coffee_etl/adapters/sources/http_poll.py`（`HttpPollSource` 分页游标与 `CheckpointStore`）与 `src/coffee_etl/adapters/sources/oss_scan.py`（`OssScanSource` 扫描阶段仅产出轻量 `PayloadRef`），并编写 `tests/adapters/sources/test_http_and_oss_sources.py` 验证分页断点续传与延迟扫描行为。

## 4. PayloadResolver 延迟载荷加载器

- [x] 4.1 实现 `src/coffee_etl/adapters/resolvers/{composite,inline,file,http,oss}.py`（`CompositeResolver` 按 scheme 路由、`InlineResolver`、`FileResolver` 含超阈值流式分块、`HttpResolver` 429/5xx vs 4xx 分类、`OssResolver` 延迟下载与超阈值流式分块），在 `src/coffee_etl/adapters/__init__.py` 与 `src/coffee_etl/__init__.py` 导出新增公共 API，并编写 `tests/adapters/resolvers/test_resolvers.py` 验证通过。

## 5. 端到端集成测试与全量验收

- [x] 5.1 编写 `tests/integration/test_e2e_sources_and_resolvers.py`（测试 `PushSource` / `HttpPollSource` + `CompositeResolver` 延迟加载 + `BasePipeline` + `SqlBatchSink` 完整链路），运行 `uv run pytest`、`uv run ruff check .` 与 `uv run pyright` 验证全部通过且零告警。

## Workflow follow-up

- 本变更全部任务完成后，运行 `openspec verify sources-and-resolvers` 并执行 `openspec archive sources-and-resolvers` 将 `task-sources` 与 `payload-resolvers` 归档至主 specs，随后再开启 Change #5 `observability-and-cli`。
