# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## 项目概述

CDC Stream Consumer：消费 Azure SQL/SQL Server 通过 Change Event Streaming (CES) 推送到 Azure Event Hubs 或 Kafka 的变更事件，解析 CloudEvents 格式后输出为简化 JSON / Avro。设计文档位于 `docs/design/cdc_stream_consumer_design.md`（2273 行，含完整架构、SQL 模板、用户确认结论），修改架构/模块/接口前先读它。

## 构建与测试命令

```bash
# 编译
mvn -q compile

# 运行全部单测
mvn -q test

# 运行单个测试类 / 单个方法
mvn -q test -Dtest=CloudEventParserTest
mvn -q test -Dtest=CloudEventParserTest#testParseInsert

# 覆盖率报告（jacoco，BUNDLE 行覆盖率门槛 0.80）
mvn -q verify          # 触发 jacoco check；mvn test 不会触发 check
cat target/site/jacoco/jacoco.csv   # 各类覆盖率明细

# 运行应用（需先准备 ./application.yml）
mvn -q exec:java
mvn -q exec:java -Dexec.args="--config /path/to/config.yml"
```

注意：依赖较大（Azure SDK、Kafka、mssql-jdbc），首次构建会下载较多包。

## 架构要点

数据流：`SourceConnector → (MessageListener) → CloudEventParser → ChangeEvent → OutputHandler`。容错和并行是横切的两条线。

### 主服务目前走 Mock 路径，不是真实连接器
`CdcConsumerService.createConnector()` 对 EVENT_HUBS / KAFKA 分支直接实例化 `MockEventHubsConnector` / `MockKafkaConnector`（代码注释写明 "In production, use ..."）。真实的 `EventHubsConnector` / `KafkaConnector` 已实现且各自有单测，但主服务流程**不会走到它们**。改动连接器选型时务必同步此处工厂方法，否则真实 SDK 路径不会被任何测试覆盖。

### 并行消费模块已实现但未接入主服务
`parallel/` 包（`ParallelConsumerManager` → `ConsumerWorker` → `SharedOutputQueue` → `BatchOutputWriter`）完整实现且有独立单测，但 `CdcConsumerService` 用的是单线程 `connector.startConsuming(this)` listener 模式，并未调用并行管理器。高吞吐路径（设计 3.6 节）目前在主流程中是悬空的。

### CloudEvents 解析的两段式 + 拆分重组
- `CloudEventParser` 先解析顶层 CloudEvents 属性，再对 `data` 字段（嵌套 JSON 字符串）二次解析；`eventrow.old` / `current` 也是 JSON 字符串需二次解析。
- 大消息拆分由 `SplitAssembler` 按 `logicalid` 缓存分段，收到 `finalsegment` 且数量匹配后按 `segmentindex` 排序合并；未完成时 `parser.parse()` 返回 `null`，上层据此跳过。有过期分段清理逻辑。改解析逻辑时这三层嵌套字符串是常见踩坑点。

### 输出采用策略模式
`OutputFormatStrategy`（`SimplifiedJsonFormatStrategy` / `AvroFormatStrategy`）负责序列化，`OutputHandler`（`FileOutputHandler` / `LogOutputHandler`）负责落盘。新增输出格式只需实现策略接口并注册到 `FileOutputHandler` 的 `FORMAT_STRATEGIES` map。

### 容错策略：出错即停，不用死信队列
`ErrorHandler` 遇不可恢复错误时保存最后 checkpoint、写 `failed_message_*.json`、停止应用等待人工介入（设计 3.5.2 节用户明确确认）。不要改成异步重试/死信队列，这会破坏数据一致性前提。Checkpoint 持久化在 `output.outputPath` 下的 `checkpoint.json`。

### CES 自动配置
`CesConfigurator` 驱动 `CesSqlExecutor` 执行 `sp_cdc_enable_db` / `sp_cdc_enable_table` / `sp_cdc_configure_stream` 等 SQL（设计 3.1.3 节有模板）。配置 SQL 多为字符串拼接，改动时注意注入风险与转义。

## 配置入口

应用通过 `--config` 或位置参数加载 YAML（`CdcConsumerApplication.getConfigPath`），默认 `./application.yml`。`application.yml` 是带注释的示例模板；密码用 `${ENV_VAR}` 占位，由 `ConfigLoader` 解析环境变量。包结构 `com.example.cdc.{config,configurator,connector,parser,output,faulttolerance,parallel,service}` 与设计文档第 4 节项目结构一一对应。

## 已知差距（与设计文档不一致）

- 设计清单中 `AzureSqlClient` / `StreamValidator` / `QueueOutputHandler` / `RetryManager` / `ConfigurationService` / `JsonUtils` 未单独创建，相关职责被合并进 `CesConfigurator` / `CesSqlExecutor` / `ErrorHandler` 等。若新增这些类需同步更新设计文档第 4.1 节文件清单。
- `CesConfigurator`、真实 `EventHubsConnector` / `KafkaConnector`、`CdcConsumerApplication` 行覆盖率不足 80%，改动这些类时注意补测。
- 集成测试（真实 Azure SQL + Event Hubs 端到端）尚未实现。

## 测试样本

`src/test/resources/sample_messages/` 下有 `insert_message.json` / `update_message.json` / `delete_message.json`，是 CloudEvents 消息的真实样本，编写解析相关测试时直接复用。
