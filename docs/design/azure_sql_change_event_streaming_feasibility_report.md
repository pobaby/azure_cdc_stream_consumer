# Azure SQL Change Event Streaming 可行性研究报告

**报告日期**: 2026-05-07
**报告人**: 数据库迁移架构师
**研究主题**: 使用 Azure SQL Change Event Streaming 替代轮询 CDC 表方案
**修订记录**:
- v1.0 (2026-04-22): 初版报告
- v1.1 (2026-05-07): 根据最新官方文档修正 Managed Instance 支持状态、认证方式、配置示例等

---

## 1. 功能概述

### 1.1 什么是 Change Event Streaming

Azure SQL Database 的 **Change Event Streaming**（也称为 CDC Streams）是一项原生功能，可将数据库增量变更事件（Insert/Update/Delete）实时推送至外部消息系统，如：
- **Azure Event Hubs**
- **Azure Event Grid**
- **Azure Service Bus**
- **Microsoft Fabric Real-Time Intelligence**

该功能基于现有的 CDC 技术基础设施，但将传统的"拉取"模式改为"推送"模式，避免了轮询 CDC 表的开销。

### 1.2 工作原理

```
┌─────────────────────────────────────────────────────────────────┐
│                    Azure SQL Database                            │
│  ┌──────────┐    ┌──────────┐    ┌────────────────────────────┐ │
│  │ 源表     │───▶│ Transaction│───▶│ CDC Capture Process       │ │
│  │ (Source) │    │   Log     │    │ (异步读取事务日志)         │ │
│  └──────────┘    └──────────┘    └─────────┬──────────────────┘ │
└─────────────────────────────────────────────┼───────────────────┘
                                              │
                                              ▼
                    ┌─────────────────────────────────────────┐
                    │        Stream Push Service              │
                    │   (内置推送服务，推送变更事件)            │
                    └───────────────────┬─────────────────────┘
                                        │
                    ┌───────────────────┼───────────────────┐
                    │                   │                   │
                    ▼                   ▼                   ▼
            ┌─────────────┐      ┌─────────────┐      ┌─────────────┐
            │ Event Hubs  │      │ Event Grid  │      │ Service Bus │
            └─────────────┘      └─────────────┘      └─────────────┘
```

### 1.3 与传统轮询方案对比

| 对比维度 | **轮询 CDC 表方案** | **Change Event Streaming** |
|---------|---------------------|---------------------------|
| 数据获取方式 | 拉取 (Pull) | 推送 (Push) |
| 延迟 | 1-5分钟（轮询间隔） + 1-3秒内置延迟 | 5-30秒（实时推送） |
| 数据库负载 | 高（重复查询扫描） | 低（事件驱动） |
| 架构复杂度 | 简单 | 需集成消息系统 |
| 资源消耗 | 查询计算开销 | 消息服务开销 |
| 可扩展性 | 受轮询频率限制 | 适合高吞吐量场景 |
| 事务一致性 | 需自行处理 | CloudEvents 格式保证 |

---

## 2. 功能限制与约束

### 2.1 数据库层级限制

| 限制项 | 详情 | 影响 |
|--------|------|------|
| **Azure SQL Database** | 单数据库和弹性池均支持 | ✅ 已 GA（正式发布） |
| **Azure SQL Managed Instance** | 需要 SQL Server 2025 + Always-up-to-date 更新策略 | ⚠️ 预览状态（Preview） |
| **普通 SQL Server** | 本地部署版本不支持 | ❌ 仅支持 Azure 云端数据库 |
| **服务层级** | 需要 Standard 或 Premium tier | ❌ Basic tier 不支持 CDC |
| **区域限制** | 消息服务需与 SQL Database 同区域 | ❌ 跨区域流式传输不支持 |

> **重要更新 (2026-05)**: Azure SQL Managed Instance 现已支持 Change Event Streaming（预览），这为数据库迁移产品提供了更广泛的适用场景。需注意 MI 必须运行 SQL Server 2025 并配置 Always-up-to-date 更新策略。

### 2.2 认证方式限制

| 认证方式 | 支持状态 | 适用场景 | 备注 |
|----------|---------|----------|------|
| **Managed Identity** | ✅ 推荐 | 所有 Sink 类型 | 系统/用户分配，无需存储凭证，自动轮转 |
| **SAS Token** | ✅ 支持 | Blob Storage Sink | 需手动管理，有安全风险 |
| **Connection String** | ⚠️ 部分支持 | Event Hubs | 适用于简单场景，不推荐生产环境 |
| **Entra ID (AAD)** | ✅ 支持 | 通过 Managed Identity | 与 Azure AD 完全集成 |
| **Access Keys** | ⚠️ 部分支持 | Storage Account | 需配合 SAS Token 使用 |

> **安全建议**: 生产环境强烈推荐使用 Managed Identity，避免在配置中存储任何凭证信息。

### 2.3 数据类型限制

不支持的数据类型：
- `geometry`
- `geography`
- 某些遗留数据类型

表结构限制：
- 单表超过 **1,000 列** 不支持

### 2.4 性能限制

| 指标 | 数值 | 备注 |
|------|------|------|
| **CDC 延迟** | 无 SLA 保证 | ⚠️ 不支持亚秒级延迟 |
| **典型端到端延迟** | 5-30秒 | CDC 延迟 + Event Hubs 延迟 |
| **Event Hubs 延迟** | <1秒 | 取决于 tier 和分区配置 |
| **序列化格式** | 仅 JSON | Avro/其他格式不支持 |

> **性能说明**: CDC 延迟受多个因素影响，包括 CDC 启用表数量、变更频率、数据库资源等。端到端延迟为 CDC 内部延迟与消息系统延迟的总和。

### 2.5 Event Hubs Tier 容量对比

| Tier | 最大吞吐单位 | 最大分区数 | 保留期 | 适用场景 |
|------|-------------|-----------|-------|---------|
| **Basic** | 40 TUs | 32 | 1-7天 | 开发测试、非生产环境 |
| **Standard** | 40 TUs | 32 | 1-7天 | 中等吞吐量、一般业务 |
| **Premium** | 16 PUs | 100/PU (上限200) | 最多90天 | 关键任务、高性能需求 |
| **Dedicated** | 20 CUs | 1024/CU (上限2000) | 最多90天 | 高吞吐量、大规模场景 |

> **TU/PU/CU 说明**:
> - **TU (Throughput Unit)**: Standard tier，每 TU 提供 1 MB/s 入口 + 2 MB/s 出口 + 1000 events/s
> - **PU (Processing Unit)**: Premium tier，提供更稳定的性能和隔离
> - **CU (Capacity Unit)**: Dedicated tier，专用资源，最高性能

### 2.6 弹性池场景注意事项

对于 Azure SQL Database 弹性池部署：

| 注意事项 | 说明 |
|---------|------|
| **CDC 数据库数量限制** | CDC 启用的数据库数量不应超过弹性池的 vCores 数量 |
| **共享资源监控** | 多个 CDC 数据库共享资源时需监控性能 |
| **Retention 调优** | CDC retention period 调短可帮助清理进程跟上变更速度 |
| **资源隔离** | 高变更频率场景建议使用独立数据库而非弹性池 |

### 2.7 Azure SQL Managed Instance 使用条件

对于 Azure SQL Managed Instance 部署：

| 条件 | 要求 | 说明 |
|------|------|------|
| **SQL Server 版本** | SQL Server 2025 | 必须是最新版本 |
| **更新策略** | Always-up-to-date | 自动接收最新功能更新 |
| **功能状态** | 预览（Preview） | 非 GA，可能有功能变更 |
| **Region** | 与 Event Hubs 同区域 | 跨区域流式传输不支持 |
| **配置检查** | 启用 CDC 后验证流状态 | DDL 操作会暂停流，需手动恢复 |

### 2.8 DDL 变更影响

- **DDL 操作会暂停流式传输**
- 需要手动恢复流（resume stream）
- 影响表结构变更的连续性

---

## 3. 配置示例

### 3.1 启用 CDC

```sql
-- 在数据库级别启用 CDC
EXEC sys.sp_cdc_enable_db;

-- 在表级别启用 CDC
EXEC sys.sp_cdc_enable_table
    @source_schema = 'dbo',
    @source_table = 'Orders',
    @role_name = NULL;
```

### 3.2 配置流式推送

```sql
-- 配置推送到 Event Hubs（使用 Managed Identity，推荐方式）
EXEC sys.sp_cdc_configure_stream
    @source_schema = 'dbo',
    @source_table = 'Orders',
    @stream_name = 'Orders_CDC_Stream',
    @sink_type = 'eventhub',
    @sink_configuration = N'{
        "namespace": "your-namespace.servicebus.windows.net",
        "event_hub_name": "cdc-events",
        "authentication": {
            "type": "managed_identity"
        }
    }';

-- 配置推送到 Event Hubs（使用 Connection String，备用方式）
EXEC sys.sp_cdc_configure_stream
    @source_schema = 'dbo',
    @source_table = 'Orders',
    @stream_name = 'Orders_CDC_Stream_CS',
    @sink_type = 'eventhub',
    @sink_configuration = N'{
        "connection_string": "Endpoint=sb://your-namespace.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=your-key",
        "event_hub_name": "cdc-events"
    }';
```

### 3.2.1 支持的 Sink 类型

| Sink 类型 | sink_type 参数值 | 适用场景 |
|----------|-----------------|----------|
| **Event Hubs** | `'eventhub'` | 高吞吐量、事件驱动架构、实时处理 |
| **Kafka** | `'kafka'` | Apache Kafka 集成、跨平台兼容 |
| **Blob Storage** | `'blob'` | 数据归档、冷存储、离线分析 |
| **Synapse** | `'synapse'` | 数据分析、OLAP 场景 |
| **Fabric Eventstreams** | Fabric 集成 | Microsoft Fabric Real-Time Intelligence |

### 3.3 消费端示例 (Event Hubs Consumer)

```csharp
// 使用 Azure Event Hubs SDK 消费变更事件
public async Task ProcessChangesAsync(EventData[] events)
{
    foreach (var eventData in events)
    {
        // CloudEvents 格式
        var cloudEvent = CloudEvent.Parse(eventData.Body.ToArray());

        // 解析变更数据
        var changeData = JsonSerializer.Deserialize<ChangeEvent>(cloudEvent.Data);

        // 处理变更: Insert/Update/Delete
        switch (changeData.Operation)
        {
            case "Insert":
                await HandleInsertAsync(changeData.NewValues);
                break;
            case "Update":
                await HandleUpdateAsync(changeData.NewValues, changeData.OldValues);
                break;
            case "Delete":
                await HandleDeleteAsync(changeData.OldValues);
                break;
        }
    }
}
```

---

## 4. 适用场景分析

### 4.1 推荐使用场景

| 场景 | 适用原因 |
|------|---------|
| ✅ 高变更频率场景 | 推送模式避免轮询开销，延迟更低 |
| ✅ 实时数据同步需求 | 5-30秒延迟满足大多数实时场景 |
| ✅ 事件驱动架构 | 与 Event Hubs/Kafka 无缝集成 |
| ✅ 多下游消费者 | 多个消费者可订阅同一 Event Hub |
| ✅ 简化运维 | 无需管理轮询任务调度 |

### 4.2 不推荐使用场景

| 场景 | 不适用原因 |
|------|-----------|
| ❌ 普通 SQL Server（本地部署） | 功能不支持，仅限 Azure 云端数据库 |
| ❌ Azure SQL MI（非 SQL Server 2025） | 需 SQL Server 2025 + Always-up-to-date |
| ❌ 跨区域数据同步 | 区域限制，消息服务必须同区域 |
| ❌ 需要 Avro/自定义序列化 | 仅支持 JSON |
| ❌ 频繁 DDL 变更 | DDL 会暂停流，需手动恢复 |
| ❌ 需要精确控制消费位点 | 消费位点由消息系统管理 |
| ❌ 亚秒级延迟需求 | CDC 不支持亚秒级延迟 |
| ❌ 需要捕获全量变更历史 | CDC 表仍可查询历史记录，流仅推送增量 |

---

## 5. 与现有产品对比

### 5.1 功能对标分析

| 功能 | **阿里云 DTS** | **Debezium** | **Change Event Streaming** |
|------|---------------|--------------|---------------------------|
| 数据源 | 多种数据库 | SQL Server/MySQL/PostgreSQL | Azure SQL DB + MI（预览） |
| 输出格式 | 自定义 | Avro/JSON/Protobuf | JSON (CloudEvents) + Kafka |
| 部署方式 | SaaS 服务 | Kafka Connect | 原生集成 |
| 事务保证 | 强一致性 | 强一致性 | CloudEvents 格式 |
| 延迟 | <1秒 | <1秒 | 5-30秒 |
| 成本 | 按流量计费 | 自建 Kafka 成本 | Event Hubs 计费 |

### 5.2 现有方案迁移适配

你的产品目前采用轮询 CDC 表方案：

```
现有架构:
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│ SQL Server  │───▶│ CDC Tables  │───▶│ Polling Job │───▶ Local Storage
│ (Source)    │    │ (CD表)      │    │ (轮询任务)   │
└─────────────┘    └─────────────┘    └─────────────┘

新架构 (Azure SQL):
┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│ Azure SQL   │───▶│ CDC Capture │───▶│ Event Hubs  │───▶│ Consumer    │───▶ Local Storage
│ Database    │    │ Process     │    │             │    │ Application │
└─────────────┘    └─────────────┘    └─────────────┘    └─────────────┘
```

---

## 6. 风险评估

### 6.1 技术风险

| 风险 | 级别 | 描述 | 缓解措施 |
|------|------|------|---------|
| 功能仍在预览 | 🟡 中 | 部分功能可能变更 | 关注官方更新，GA 后再大规模部署 |
| 区域限制 | 🟡 中 | 消息服务必须同区域 | 统一部署区域 |
| DDL 暂停流 | 🟡 中 | 表结构变更中断流 | 建立变更恢复流程 |
| 仅支持 JSON | 🟢 低 | 序列化格式单一 | 可在消费端转换 |
| 10K events/秒限制 | 🟡 中 | 高吞吐量场景受限 | 申请提升配额 |

### 6.2 运营风险

| 风险 | 级别 | 描述 | 缓解措施 |
|------|------|------|---------|
| 依赖 Event Hubs | 🟡 中 | 新增基础设施依赖 | 监控 Event Hubs 健康状态 |
| 消费位点管理 | 🟢 低 | 由消息系统管理 | 利用 Event Hubs checkpoint |
| 错误重试机制 | 🟡 中 | 需自行实现 | 建立消费端重试逻辑 |

### 6.3 成本风险

| 成本项目 | 说明 |
|----------|------|
| CDC 功能 | Standard/Premium tier 包含，无额外费用 |
| Event Hubs | 按吞吐单元计费，高吞吐量成本较高 |
| 存储成本 | CDC 表仍占用存储空间 |

---

## 7. 结论与建议

### 7.1 可行性结论

| 评估维度 | 结论 |
|----------|------|
| **技术可行性** | ✅ 可行 - Azure SQL Database 已 GA，Managed Instance 预览 |
| **架构兼容性** | ✅ 高度兼容 - 支持多种 Sink 类型，可适配现有消费架构 |
| **性能提升** | ✅ 明显提升 - 延迟降低，数据库资源消耗减少 |
| **成本评估** | 🟡 需评估 - Event Hubs 成本需根据吞吐量核算 |
| **适用范围** | ✅ 扩展 - 现支持 Azure SQL DB + MI（预览），覆盖更多场景 |

> **重要更新**: Azure SQL Managed Instance 的支持（预览）扩展了该方案的适用范围，对于数据库迁移产品而言，这意味着可以支持更多源端数据库类型。

### 7.2 实施建议

#### 短期行动 (1-2周)

1. **搭建原型验证环境**
   - 创建 Azure SQL Database (Standard tier)
   - 配置 Event Hubs
   - 测试 CDC Streams 功能

2. **性能基准测试**
   - 测试吞吐量上限
   - 测试延迟分布
   - 测试消费端处理能力

#### 中期规划 (1-2月)

1. **重构消费端模块**
   - 实现 Event Hubs Consumer
   - 实现 CloudEvents 解析
   - 实现重试和错误处理机制

2. **混合架构方案**
   - Azure SQL: 使用 Change Event Streaming
   - 普通 SQL Server: 保持轮询 CDC 表方案
   - 统一下游处理接口

#### 长期规划 (3-6月)

1. **生产部署**
   - 监控告警体系
   - 运维文档和流程
   - DDL 变更恢复流程

2. **功能扩展**
   - 支持多表并行流
   - 支持自定义消费位点
   - 支持断点续传

### 7.3 最终建议

**建议采用渐进式迁移策略**：

1. **Azure SQL Database 场景** - 优先采用 Change Event Streaming（已 GA，生产可用）
2. **Azure SQL Managed Instance 场景** - 试点采用 Change Event Streaming（预览，适合非关键业务）
3. **普通 SQL Server 场景** - 保持现有轮询 CDC 表方案作为兜底
4. **统一消费端接口** - 根据数据源类型选择捕获方式

```
推荐架构:
                    ┌─────────────────────────────────────┐
                    │         统一消费端接口               │
                    │  (Unified Consumer Interface)       │
                    └───────────────────┬─────────────────┘
                                        │
            ┌───────────────────────────┼───────────────────────┐
            │                           │                       │
            ▼                           ▼                       ▼
    ┌─────────────┐             ┌─────────────┐           ┌─────────────┐
    │ Azure SQL   │             │ Azure SQL   │           │ SQL Server  │
    │ Database    │             │ Managed     │           │ (本地部署)  │
    │             │             │ Instance    │           │             │
    │ CDC Streams │             │ CDC Streams │           │ Polling CDC │
    │ (GA)        │             │ (Preview)   │           │ Tables      │
    └──────┬──────┘             └──────┬──────┘           └──────┬──────┘
           │                           │                       │
           ▼                           ▼                       ▼
    ┌─────────────┐             ┌─────────────┐           ┌─────────────┐
    │ Event Hubs  │             │ Event Hubs  │           │ Polling Job │
    │ (推荐)      │             │ (推荐)      │           │ (兜底方案)  │
    └─────────────┘             └─────────────┘           └─────────────┘
```

> **建议**: 对于数据库迁移产品，可以将 Azure SQL DB 和 MI 作为 Change Event Streaming 的主要支持场景，普通 SQL Server 作为兼容性兜底方案。

---

## 8. 参考资源

### 官方文档
- [Change Event Streaming Overview - Microsoft Learn](https://learn.microsoft.com/en-us/sql/relational-databases/track-changes/change-event-streaming/overview?view=sql-server-ver17)
- [Change Event Streaming Configure - Microsoft Learn](https://learn.microsoft.com/en-us/sql/relational-databases/track-changes/change-event-streaming/configure?view=sql-server-ver17)
- [Azure SQL Database CDC Overview - Microsoft Learn](https://learn.microsoft.com/en-us/azure/azure-sql/database/change-data-capture-overview)
- [CDC Streams to External Destinations - Microsoft Learn](https://learn.microsoft.com/en-us/azure/azure-sql/database/change-data-capture-streams)
- [Azure SQL Managed Instance Release Notes - March 2026](https://learn.microsoft.com/en-us/azure/azure-sql/managed-instance/doc-changes-updates-release-notes-whats-new)
- [Event Hubs Quotas and Limits - Microsoft Learn](https://learn.microsoft.com/en-us/azure/event-hubs/event-hubs-quotas)
- [Event Hubs About - Microsoft Learn](https://learn.microsoft.com/en-us/azure/event-hubs/event-hubs-about)
- [Fabric Event Streams SQL Database CDC - Microsoft Learn](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/event-streams/sources/sql-database-cdc)

### 社区博客
- [Stream data in near real-time from SQL to Azure Event Hubs - Public Preview](https://techcommunity.microsoft.com/blog/azuresqlblog/stream-data-in-near-real-time-from-sql-to-azure-event-hubs---public-preview/4470724)
- [Stream data in near real-time from SQL MI to Azure Event Hubs - Public Preview](https://techcommunity.microsoft.com/blog/azuresqlblog/stream-data-in-near-real-time-from-sql-mi-to-azure-event-hubs---public-preview/4504212)

### 社区资源
- [Azure-Samples: CDC Streams Event Hubs Demo](https://github.com/Azure-Samples/azure-sql-db-cdc-streams-event-hubs)
- [Microsoft Tech Community: Azure SQL Blog](https://techcommunity.microsoft.com/t5/azure-sql-blog/)

---

**报告结论**: Change Event Streaming 功能技术上可行，Azure SQL Database 已 GA，Managed Instance 处于预览阶段。该方案能够显著降低延迟和资源消耗，扩展支持更多 Azure 数据库类型，建议在 Azure SQL 场景采用，同时保留现有轮询方案作为本地 SQL Server 的兼容方案。对于数据库迁移产品，此方案可覆盖 Azure SQL Database 和 Managed Instance 两大核心场景。