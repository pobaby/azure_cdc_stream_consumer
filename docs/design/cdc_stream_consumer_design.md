# CDC Stream Consumer 详细设计文档

## Context

### 背景
数据库迁移产品需要从 Azure SQL/SQL Server 通过 Change Event Streaming (CES) 功能获取增量变更数据。CES 将变更事件推送至 Event Hubs 或 Kafka，需要开发消费端组件来接收、解析、存储这些变更数据。

### 目标
1. 简化用户配置：用户只需填写源端数据库、Event Hubs/Kafka、捕获表信息，自动完成 CES 配置
2. 开发消费端：从 Event Hubs/Kafka 消费数据、解析 CloudEvents 格式、输出/存储解析结果
3. 支持断点续传和异常处理
4. Event Hubs 和自建 Kafka 作为两种可选数据源

### 不在范围内
- 全量迁移、全量和增量衔接
- 目标库格式转换、目标库写入
- 现有轮询方案融合

---

## 1. CES 消息格式分析

### 1.1 CloudEvents 顶层属性

| 属性 | 类型 | 必需 | 说明 |
|------|------|------|------|
| specversion | String | Required | CloudEvents 规范版本，固定 "1.0" |
| type | String | Required | 事件类型，格式 "com.microsoft.SQL.CES.DML.V{n}" |
| source | String | Required | 事件源，目前固定 "/" |
| id | String | Required | 事件唯一ID (UUID) |
| logicalid | String | Extension | 逻辑ID，大消息拆分时用于识别同一逻辑消息 |
| time | Timestamp | Optional | UTC 时间戳，事务提交时间 |
| datacontenttype | String | Optional | 数据内容类型，"application/json" |
| operation | String | Extension | 操作类型：INS/UPD/DEL |
| segmentindex | Integer | Extension | 分段索引，大消息拆分时的位置 |
| finalsegment | Boolean | Extension | 是否为最后分段 |
| data | String | Optional | 实际变更数据，JSON字符串 |

### 1.2 Data 属性结构

```json
{
  "eventsource": {
    "db": "database_name",
    "schema": "dbo",
    "tbl": "Purchases",
    "cols": [
      {"name": "purchase_id", "type": "int", "index": 0},
      {"name": "customer_name", "type": "varchar(100)", "index": 1}
    ],
    "pkkey": [
      {"columnname": "purchase_id", "value": "105"}
    ],
    "transaction": {
      "commitlsn": "...",
      "beginlsn": "...",
      "sequencenumber": 1,
      "committime": "..."
    }
  },
  "eventrow": {
    "old": "{}",       // JSON字符串，INSERT时为空
    "current": "{...}" // JSON字符串，DELETE时为空
  }
}
```

### 1.3 操作类型对应的数据填充规则

| 操作 | operation | old | current |
|------|-----------|-----|---------|
| INSERT | INS | {} 空对象 | 新插入的行数据 |
| UPDATE | UPD | 更新前的行数据 | 更新后的行数据 |
| DELETE | DEL | 删除前的行数据 | {} 空对象 |

### 1.4 大消息拆分处理

当单条变更数据超过 Event Hubs 消息大小限制时，CES 会拆分为多条消息：
- 使用 `logicalid` 识别属于同一逻辑消息的所有分段
- 使用 `segmentindex` 确定分段顺序
- 使用 `finalsegment` 判断是否为最后分段

---

## 2. 系统架构设计

### 2.1 整体架构

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          CDC Stream Consumer System                          │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     Configuration Module (Java)                      │   │
│  │  ┌───────────────┐  ┌───────────────┐  ┌───────────────┐           │   │
│  │  │ Config Input  │──▶│ Config Builder│──▶│ CES Setup    │           │   │
│  │  │ (用户配置)    │  │ (配置构建)    │  │ (自动配置CES) │           │   │
│  │  └───────────────┘  └───────────────┘  └───────────────┘           │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                      │                                      │
│                                      ▼                                      │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     Consumer Module (Java)                           │   │
│  │  ┌───────────────┐  ┌───────────────┐  ┌───────────────┐           │   │
│  │  │ Source        │──▶│ Parser        │──▶│ Output       │           │   │
│  │  │ Connector     │  │ (CloudEvents) │  │ Handler       │           │   │
│  │  │               │  │               │  │               │           │   │
│  │  │ ┌───────────┐ │  │ ┌───────────┐ │  │ ┌───────────┐ │           │   │
│  │  │ │Event Hubs │ │  │ │Split      │ │  │ │File Output│ │           │   │
│  │  │ │Connector  │ │  │ │Assembler  │ │  │ │Handler    │ │           │   │
│  │  │ └───────────┘ │  │ └───────────┘ │  │ └───────────┘ │           │   │
│  │  │ ┌───────────┐ │  │ ┌───────────┐ │  │ ┌───────────┐ │           │   │
│  │  │ │Kafka      │ │  │ │Operation  │ │  │ │Queue      │ │           │   │
│  │  │ │Connector  │ │  │ │Parser     │ │  │ │Output     │ │           │   │
│  │  │ └───────────┘ │  │ └───────────┘ │  │ └───────────┘ │           │   │
│  │  └───────────────┘  └───────────────┘  └───────────────┘           │   │
│  │                                                                     │   │
│  │  ┌───────────────────────────────────────────────────────────────┐ │   │
│  │  │              Fault Tolerance & Recovery Module                 │ │   │
│  │  │  ┌───────────────┐  ┌───────────────┐  ┌───────────────┐     │ │   │
│  │  │  │Checkpoint     │  │ Error Handler │  │ Retry Manager │     │ │   │
│  │  │  │Manager        │  │               │  │               │     │ │   │
│  │  │  └───────────────┘  └───────────────┘  └───────────────┘     │ │   │
│  │  └───────────────────────────────────────────────────────────────┘ │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 2.2 模块职责划分

| 模块 | 职责 | 核心类 |
|------|------|--------|
| **Configuration Module** | 用户配置管理、CES 自动配置 | CesConfigurator, AzureSqlClient |
| **Source Connector** | 连接 Event Hubs/Kafka，消费消息 | EventHubsConnector, KafkaConnector |
| **Parser** | 解析 CloudEvents，处理大消息拆分 | CloudEventParser, SplitAssembler |
| **Output Handler** | 输出/存储解析后的数据 | FileOutputHandler, QueueOutputHandler |
| **Fault Tolerance** | 断点续传、错误处理、重试 | CheckpointManager, ErrorHandler |

---

## 3. 详细模块设计

### 3.1 Configuration Module (配置模块)

#### 3.1.1 用户配置模型

```java
@Data
public class CesStreamConfig {
    // 源端数据库配置
    private SourceDatabaseConfig sourceDatabase;

    // 消息系统配置 (用户选择一种)
    private MessageSystemConfig messageSystem;

    // 捕获表配置
    private List<TableCaptureConfig> tables;

    // 输出配置
    private OutputConfig output;
}

@Data
public class SourceDatabaseConfig {
    private String host;               // Azure SQL 主机名
    private int port;                  // 端口，默认 1433
    private String database;           // 数据库名
    private String username;           // 用户名
    private String password;           // 密码
    private AuthenticationType authType; // MANAGED_IDENTITY / SQL_AUTH
}

@Data
public class MessageSystemConfig {
    private MessageSystemType type;    // EVENT_HUBS / KAFKA
    private String namespace;          // Event Hubs namespace 或 Kafka bootstrap servers
    private String eventHubName;       // Event Hub 名称 (仅 Event Hubs)
    private String topic;              // Kafka topic (仅 Kafka)
    private AuthenticationConfig auth; // 认证配置
    private String consumerGroup;      // 消费组名称
}

@Data
public class TableCaptureConfig {
    private String schema;             // 表 schema，默认 dbo
    private String tableName;          // 表名
    private List<String> columns;      // 要捕获的列，空则捕获全部
}

@Data
public class OutputConfig {
    private OutputType type;           // FILE / QUEUE / LOG
    private String outputPath;         // 文件输出路径 (FILE)
    private String queuePath;          // 队列路径 (QUEUE)
}
```

#### 3.1.2 CES 自动配置流程

```
用户输入配置 → CesConfigurator → 执行以下步骤:
│
│  1. 连接源端数据库验证
│     ├─ 验证数据库连接
│     ├─ 验证 CDC 是否已启用
│     └─ 检查表是否存在
│
│  2. 启用 CDC (如果未启用)
│     ├─ sp_cdc_enable_db
│     └─ sp_cdc_enable_table (对每个表)
│
│  3. 配置 CDC Stream
│     ├─ sp_cdc_configure_stream (对每个表)
│     └─ 配置认证方式
│
│  4. 启动 Stream
│     ├─ sp_cdc_start_stream
│     └─ 验证 Stream 状态
│
│  5. 保存配置到本地
│     ├─ 生成 checkpoint 配置
│     └─ 保存消费组信息
│
▼  配置完成，返回 Stream 状态
```

#### 3.1.3 CES 配置 SQL 模板

```java
public class CesSqlExecutor {

    // 启用数据库 CDC
    public void enableDbCdc(Connection conn) {
        String sql = "IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = DB_NAME() AND is_cdc_enabled = 1) " +
                     "EXEC sys.sp_cdc_enable_db";
        conn.createStatement().execute(sql);
    }

    // 启用表 CDC
    public void enableTableCdc(Connection conn, String schema, String table) {
        String sql = String.format(
            "IF NOT EXISTS (SELECT 1 FROM sys.tables t " +
            "JOIN sys.change_tables ct ON t.object_id = ct.source_object_id " +
            "WHERE t.name = '%s' AND SCHEMA_NAME(t.schema_id) = '%s') " +
            "EXEC sys.sp_cdc_enable_table @source_schema = '%s', @source_table = '%s', @role_name = NULL",
            table, schema, schema, table
        );
        conn.createStatement().execute(sql);
    }

    // 配置 Stream (Event Hubs)
    public void configureStreamForEventHubs(Connection conn, TableCaptureConfig table,
                                             MessageSystemConfig msgConfig) {
        String sinkConfig = buildEventHubsSinkConfig(msgConfig);
        String sql = String.format(
            "EXEC sys.sp_cdc_configure_stream " +
            "@source_schema = '%s', @source_table = '%s', " +
            "@stream_name = '%s_stream', @sink_type = 'eventhub', " +
            "@sink_configuration = N'%s'",
            table.getSchema(), table.getTableName(),
            table.getTableName(), sinkConfig
        );
        conn.createStatement().execute(sql);
    }

    // 构建 Event Hubs sink 配置 JSON
    private String buildEventHubsSinkConfig(MessageSystemConfig config) {
        JsonObject json = new JsonObject();
        json.addProperty("namespace", config.getNamespace());
        json.addProperty("event_hub_name", config.getEventHubName());

        JsonObject auth = new JsonObject();
        auth.addProperty("type", config.getAuth().getType().getValue());
        json.add("authentication", auth);

        return json.toString();
    }
}
```

### 3.2 Source Connector (数据源连接器)

#### 3.2.1 接口设计

```java
public interface SourceConnector {

    /**
     * 初始化连接器
     */
    void initialize(MessageSystemConfig config) throws ConnectorException;

    /**
     * 开始消费消息
     * @param listener 消息监听器
     */
    void startConsuming(MessageListener listener) throws ConnectorException;

    /**
     * 停止消费
     */
    void stopConsuming();

    /**
     * 获取当前消费位点
     */
    Checkpoint getCurrentCheckpoint();

    /**
     * 从指定位点开始消费 (断点续传)
     */
    void seekToCheckpoint(Checkpoint checkpoint) throws ConnectorException;

    /**
     * 提交消费位点
     */
    void commitCheckpoint(Checkpoint checkpoint);

    /**
     * 关闭连接器
     */
    void close();
}
```

#### 3.2.2 Event Hubs Connector 实现

```java
public class EventHubsConnector implements SourceConnector {

    private EventHubConsumerClient consumerClient;
    private MessageSystemConfig config;

    @Override
    public void initialize(MessageSystemConfig config) {
        this.config = config;

        // 构建 Event Hubs 连接
        EventHubClientBuilder builder = new EventHubClientBuilder()
            .fullyQualifiedNamespace(config.getNamespace())
            .eventHubName(config.getEventHubName())
            .consumerGroup(config.getConsumerGroup());

        // 根据认证类型设置凭证
        if (config.getAuth().getType() == AuthenticationType.MANAGED_IDENTITY) {
            builder.credential(new DefaultAzureCredentialBuilder().build());
        } else {
            builder.connectionString(config.getAuth().getConnectionString());
        }

        this.consumerClient = builder.buildConsumerClient();
    }

    @Override
    public void startConsuming(MessageListener listener) {
        // 从最早开始消费，或从保存的 checkpoint 开始
        EventPosition startPosition = EventPosition.fromEnqueuedTime(Instant.now());

        consumerClient.receiveFromPartition(
            getPartitionId(),
            startPosition,
            event -> {
                // 构造消息对象
                Message message = new Message(
                    event.getData().getBodyAsString(),
                    event.getPartitionKey(),
                    event.getSequenceNumber(),
                    event.getEnqueuedTime()
                );
                listener.onMessage(message);
            },
            error -> listener.onError(error)
        );
    }

    @Override
    public Checkpoint getCurrentCheckpoint() {
        // 返回当前消费的 sequence number 和 enqueued time
        return new Checkpoint(
            config.getEventHubName(),
            getPartitionId(),
            lastSequenceNumber,
            lastEnqueuedTime
        );
    }

    @Override
    public void seekToCheckpoint(Checkpoint checkpoint) {
        EventPosition position = EventPosition.fromSequenceNumber(checkpoint.getSequenceNumber());
        // 重新订阅
        consumerClient.receiveFromPartition(checkpoint.getPartitionId(), position, ...);
    }
}
```

#### 3.2.3 Kafka Connector 实现

```java
public class KafkaConnector implements SourceConnector {

    private KafkaConsumer<String, String> consumer;
    private MessageSystemConfig config;

    @Override
    public void initialize(MessageSystemConfig config) {
        this.config = config;

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getNamespace());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, config.getConsumerGroup());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"); // 手动提交

        // SASL 认证配置
        if (config.getAuth().getType() == AuthenticationType.SASL_PLAIN) {
            props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
            props.put(SaslConfigs.SASL_MECHANISM, "PLAIN");
            props.put(SaslConfigs.SASL_JAAS_CONFIG,
                "org.apache.kafka.common.security.plain.PlainLoginModule required " +
                "username=\"" + config.getAuth().getUsername() + "\" " +
                "password=\"" + config.getAuth().getPassword() + "\";");
        }

        this.consumer = new KafkaConsumer<>(props);
    }

    @Override
    public void startConsuming(MessageListener listener) {
        consumer.subscribe(Collections.singletonList(config.getTopic()));

        while (running) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
            for (ConsumerRecord<String, String> record : records) {
                Message message = new Message(
                    record.value(),
                    record.key(),
                    record.offset(),
                    Instant.ofEpochMilli(record.timestamp())
                );
                listener.onMessage(message);
            }
        }
    }

    @Override
    public Checkpoint getCurrentCheckpoint() {
        return new KafkaCheckpoint(
            config.getTopic(),
            currentPartition,
            currentOffset
        );
    }

    @Override
    public void seekToCheckpoint(Checkpoint checkpoint) {
        if (checkpoint instanceof KafkaCheckpoint kp) {
            consumer.seek(new TopicPartition(kp.getTopic(), kp.getPartition()), kp.getOffset());
        }
    }

    @Override
    public void commitCheckpoint(Checkpoint checkpoint) {
        // 手动提交 offset
        consumer.commitSync();
    }
}
```

### 3.3 Parser Module (解析模块)

#### 3.3.1 CloudEvents 解析模型

```java
@Data
public class CloudEventMessage {
    private String specversion;        // "1.0"
    private String type;               // "com.microsoft.SQL.CES.DML.V1"
    private String source;             // "/"
    private String id;                 // UUID
    private String logicalid;          // 逻辑ID
    private Instant time;              // 时间戳
    private String datacontenttype;    // "application/json"
    private OperationType operation;   // INS / UPD / DEL
    private int segmentindex;          // 分段索引
    private boolean finalsegment;      // 是否最后分段
    private ChangeEventData data;      // 变更数据
}

@Data
public class ChangeEventData {
    private EventSource eventsource;
    private EventRow eventrow;
}

@Data
public class EventSource {
    private String db;                 // 数据库名
    private String schema;             // schema
    private String tbl;                // 表名
    private List<ColumnInfo> cols;     // 列信息
    private List<PrimaryKeyInfo> pkkey; // 主键
    private TransactionInfo transaction; // 事务信息
}

@Data
public class ColumnInfo {
    private String name;
    private String type;
    private int index;
}

@Data
public class EventRow {
    private Map<String, Object> old;     // 旧值
    private Map<String, Object> current; // 新值
}

public enum OperationType {
    INS("INS"),  // Insert
    UPD("UPD"),  // Update
    DEL("DEL");  // Delete

    private final String value;
}
```

#### 3.3.2 CloudEvents Parser 实现

```java
public class CloudEventParser {

    private final Gson gson;
    private final SplitAssembler splitAssembler;

    public CloudEventParser() {
        this.gson = new GsonBuilder()
            .registerTypeAdapter(Instant.class, new InstantDeserializer())
            .registerTypeAdapter(OperationType.class, new OperationTypeDeserializer())
            .create();
        this.splitAssembler = new SplitAssembler();
    }

    /**
     * 解析原始消息为 CloudEventMessage
     */
    public CloudEventMessage parse(String rawMessage) throws ParseException {
        // 1. 解析顶层 CloudEvents 属性
        JsonObject root = gson.fromJson(rawMessage, JsonObject.class);

        CloudEventMessage message = new CloudEventMessage();
        message.setSpecversion(root.get("specversion").getAsString());
        message.setType(root.get("type").getAsString());
        message.setId(root.get("id").getAsString());
        message.setLogicalid(root.get("logicalid").getAsString());
        message.setTime(parseInstant(root.get("time").getAsString()));
        message.setOperation(OperationType.fromValue(root.get("operation").getAsString()));
        message.setSegmentindex(root.get("segmentindex").getAsInt());
        message.setFinalsegment(root.get("finalsegment").getAsBoolean());

        // 2. 解析 data 属性 (嵌套的 JSON 字符串)
        String dataStr = root.get("data").getAsString();
        ChangeEventData data = parseChangeEventData(dataStr);
        message.setData(data);

        // 3. 处理大消息拆分
        if (!message.isFinalsegment() || message.getSegmentindex() > 0) {
            return splitAssembler.assemble(message);
        }

        return message;
    }

    /**
     * 解析 data 属性
     */
    private ChangeEventData parseChangeEventData(String dataStr) {
        JsonObject dataJson = gson.fromJson(dataStr, JsonObject.class);

        ChangeEventData data = new ChangeEventData();

        // 解析 eventsource
        EventSource source = parseEventSource(dataJson.getAsJsonObject("eventsource"));
        data.setEventsource(source);

        // 解析 eventrow (old 和 current 是 JSON 字符串，需要二次解析)
        JsonObject eventrowJson = dataJson.getAsJsonObject("eventrow");
        EventRow row = new EventRow();

        String oldStr = eventrowJson.get("old").getAsString();
        String currentStr = eventrowJson.get("current").getAsString();

        row.setOld(gson.fromJson(oldStr, new TypeToken<Map<String, Object>>(){}.getType()));
        row.setCurrent(gson.fromJson(currentStr, new TypeToken<Map<String, Object>>(){}.getType()));

        data.setEventrow(row);

        return data;
    }

    /**
     * 解析 eventsource
     */
    private EventSource parseEventSource(JsonObject sourceJson) {
        EventSource source = new EventSource();
        source.setDb(sourceJson.get("db").getAsString());
        source.setSchema(sourceJson.get("schema").getAsString());
        source.setTbl(sourceJson.get("tbl").getAsString());

        // 解析列信息
        List<ColumnInfo> cols = gson.fromJson(
            sourceJson.getAsJsonArray("cols"),
            new TypeToken<List<ColumnInfo>>(){}.getType()
        );
        source.setCols(cols);

        // 解析主键
        List<PrimaryKeyInfo> pkkey = gson.fromJson(
            sourceJson.getAsJsonArray("pkkey"),
            new TypeToken<List<PrimaryKeyInfo>>(){}.getType()
        );
        source.setPkkey(pkkey);

        return source;
    }
}
```

#### 3.3.3 SplitAssembler (大消息拆分重组)

```java
public class SplitAssembler {

    // 缓存未完成的消息分段
    private final Map<String, List<CloudEventMessage>> pendingSegments = new ConcurrentHashMap<>();

    // 分段过期时间 (避免内存溢出)
    private final Duration segmentExpireTime = Duration.ofMinutes(5);

    /**
     * 组装拆分消息
     * @param message 单个分段消息
     * @return 完整消息 (如果是最后分段)，否则返回 null
     */
    public CloudEventMessage assemble(CloudEventMessage message) {
        String logicalId = message.getLogicalid();

        if (message.isFinalsegment() && message.getSegmentindex() == 0) {
            // 单条完整消息，无需组装
            return message;
        }

        // 缓存分段
        pendingSegments.computeIfAbsent(logicalId, k -> new ArrayList<>())
            .add(message);

        // 检查是否收到所有分段
        List<CloudEventMessage> segments = pendingSegments.get(logicalId);

        // 找到 finalsegment，检查是否收到所有分段
        Optional<CloudEventMessage> lastSegment = segments.stream()
            .filter(CloudEventMessage::isFinalsegment)
            .findFirst();

        if (lastSegment.isPresent()) {
            int totalCount = lastSegment.get().getSegmentindex() + 1;
            if (segments.size() == totalCount) {
                // 所有分段已收到，组装完整消息
                CloudEventMessage assembled = assembleSegments(logicalId, segments);
                pendingSegments.remove(logicalId);
                return assembled;
            }
        }

        // 分段未完成，返回 null
        return null;
    }

    /**
     * 组装所有分段为完整消息
     */
    private CloudEventMessage assembleSegments(String logicalId, List<CloudEventMessage> segments) {
        // 按 segmentindex 排序
        segments.sort(Comparator.comparingInt(CloudEventMessage::getSegmentindex));

        // 合并 data 字段
        StringBuilder dataBuilder = new StringBuilder();
        for (CloudEventMessage segment : segments) {
            dataBuilder.append(segment.getData().getRawDataString());
        }

        // 构造完整消息
        CloudEventMessage assembled = segments.get(0).clone();
        assembled.setData(parseCompleteData(dataBuilder.toString()));
        assembled.setFinalsegment(true);

        return assembled;
    }

    /**
     * 清理过期分段 (定时任务)
     */
    public void cleanupExpiredSegments() {
        pendingSegments.entrySet().removeIf(entry -> {
            // 检查是否过期
            return entry.getValue().stream()
                .anyMatch(msg -> msg.getTime().isBefore(Instant.now().minus(segmentExpireTime)));
        });
    }
}
```

### 3.4 Output Handler (输出处理器)

#### 3.4.1 输出接口设计 (支持多格式扩展)

采用策略模式，支持多种输出格式，便于后续扩展：

```java
/**
 * 输出格式策略接口
 */
public interface OutputFormatStrategy {

    /**
     * 将 ChangeEvent 序列化为指定格式
     */
    byte[] serialize(ChangeEvent event) throws SerializationException;

    /**
     * 批量序列化
     */
    byte[] serializeBatch(List<ChangeEvent> events) throws SerializationException;

    /**
     * 获取格式名称
     */
    String getFormatName();

    /**
     * 获取文件扩展名
     */
    String getFileExtension();
}

/**
 * 输出处理器接口
 */
public interface OutputHandler {

    /**
     * 输出单条变更事件
     */
    void output(ChangeEvent event) throws OutputException;

    /**
     * 批量输出变更事件
     */
    void outputBatch(List<ChangeEvent> events) throws OutputException;

    /**
     * 初始化输出处理器
     */
    void initialize(OutputConfig config) throws OutputException;

    /**
     * 关闭输出处理器
     */
    void close();
}
```

#### 3.4.2 简化 JSON 输出格式设计

**设计原则**：
- 与 Event Hub 的 CloudEvents 格式不同，简化为更易处理的格式
- 去除冗余的元数据信息，保留核心变更数据
- 便于下游系统解析和处理

**简化后的 JSON 输出格式**：

```json
{
  "eventId": "d43f09a6-d13b-4902-86d4-17bdb5edb872",
  "eventTime": "2025-03-14T16:45:20.650Z",
  "operation": "INSERT",
  "source": {
    "database": "db1",
    "schema": "dbo",
    "table": "Purchases"
  },
  "primaryKey": {
    "purchase_id": 105
  },
  "data": {
    "purchase_id": 105,
    "customer_name": "Anna Doe",
    "product_id": 101,
    "product_name": "Game 2077",
    "price_per_item": 60,
    "quantity": 1,
    "purchase_date": "2025-03-14 16:45:01.000",
    "payment_method": "Credit Card"
  },
  "oldData": null,
  "transaction": {
    "commitLsn": "0000002C:00000300:017C",
    "commitTime": "2025-03-14T16:45:20.650Z"
  }
}
```

**简化规则**：

| CloudEvents 字段 | 简化后字段 | 说明 |
|-----------------|-----------|------|
| specversion, type, source | 删除 | 冗余信息 |
| id | eventId | 保留 |
| time | eventTime | 保留 |
| operation (INS/UPD/DEL) | operation (INSERT/UPDATE/DELETE) | 转换为更易读格式 |
| eventsource.db/schema/tbl | source.database/schema/table | 结构简化 |
| eventsource.cols | 删除 | 列元数据可选，下游可从 schema 获取 |
| eventsource.pkkey | primaryKey | 简化为对象格式 |
| eventrow.old | oldData | 嵌套时为 null (INSERT) |
| eventrow.current | data | 统一命名为 data |
| transaction | transaction | 保留事务信息 |

**JSON 格式实现**：

```java
public class SimplifiedJsonFormatStrategy implements OutputFormatStrategy {

    private final Gson gson = new GsonBuilder()
        .setDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
        .serializeNulls()  // 序列化 null 值
        .create();

    @Override
    public byte[] serialize(ChangeEvent event) throws SerializationException {
        // 转换为简化格式
        SimplifiedChangeEvent simplified = convertToSimplified(event);
        return gson.toJson(simplified).getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public byte[] serializeBatch(List<ChangeEvent> events) throws SerializationException {
        List<SimplifiedChangeEvent> simplifiedList = events.stream()
            .map(this::convertToSimplified)
            .collect(Collectors.toList());
        return gson.toJson(simplifiedList).getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public String getFormatName() {
        return "json";
    }

    @Override
    public String getFileExtension() {
        return ".json";
    }

    private SimplifiedChangeEvent convertToSimplified(ChangeEvent event) {
        SimplifiedChangeEvent simplified = new SimplifiedChangeEvent();
        simplified.setEventId(event.getEventId());
        simplified.setEventTime(event.getEventTime());
        simplified.setOperation(convertOperation(event.getOperation()));
        simplified.setSource(new SimplifiedSource(
            event.getDatabase(),
            event.getSchema(),
            event.getTableName()
        ));
        simplified.setPrimaryKey(event.getPrimaryKey());
        simplified.setData(event.getAfterValues());
        simplified.setOldData(event.getOperation() == OperationType.UPD ?
            event.getBeforeValues() : null);
        simplified.setTransaction(new SimplifiedTransaction(
            event.getTransaction().getCommitLsn(),
            event.getTransaction().getCommitTime()
        ));
        return simplified;
    }

    private String convertOperation(OperationType type) {
        switch (type) {
            case INS: return "INSERT";
            case UPD: return "UPDATE";
            case DEL: return "DELETE";
            default: return type.getValue();
        }
    }
}

@Data
class SimplifiedChangeEvent {
    private String eventId;
    private Instant eventTime;
    private String operation;
    private SimplifiedSource source;
    private Map<String, Object> primaryKey;
    private Map<String, Object> data;
    private Map<String, Object> oldData;
    private SimplifiedTransaction transaction;
}

@Data
@AllArgsConstructor
class SimplifiedSource {
    private String database;
    private String schema;
    private String table;
}

@Data
@AllArgsConstructor
class SimplifiedTransaction {
    private String commitLsn;
    private Instant commitTime;
}
```

#### 3.4.3 Avro 格式实现

```java
public class AvroFormatStrategy implements OutputFormatStrategy {

    // Avro Schema 定义
    private static final Schema SCHEMA = SchemaBuilder.record("ChangeEvent")
        .namespace("com.example.cdc")
        .fields()
            .name("eventId").type().stringType().noDefault()
            .name("eventTime").type().longType().noDefault()  // timestamp as epoch millis
            .name("operation").type().enumeration("Operation").symbols("INSERT", "UPDATE", "DELETE").noDefault()
            .name("database").type().stringType().noDefault()
            .name("schema").type().stringType().noDefault()
            .name("table").type().stringType().noDefault()
            .name("primaryKey").type().map().values().stringType().noDefault()
            .name("data").type().map().values().unionOf().nullType().and().stringType().endUnion().noDefault()
            .name("oldData").type().map().values().unionOf().nullType().and().stringType().endUnion().noDefault()
            .name("commitLsn").type().stringType().noDefault()
            .name("commitTime").type().longType().noDefault()
        .endRecord();

    private final DatumWriter<GenericRecord> datumWriter = new GenericDatumWriter<>(SCHEMA);

    @Override
    public byte[] serialize(ChangeEvent event) throws SerializationException {
        GenericRecord record = new GenericData.Record(SCHEMA);
        record.put("eventId", event.getEventId());
        record.put("eventTime", event.getEventTime().toEpochMilli());
        record.put("operation", convertOperation(event.getOperation()));
        record.put("database", event.getDatabase());
        record.put("schema", event.getSchema());
        record.put("table", event.getTableName());
        record.put("primaryKey", convertMapToStrings(event.getPrimaryKey()));
        record.put("data", convertMapToStrings(event.getAfterValues()));
        record.put("oldData", event.getOperation() == OperationType.UPD ?
            convertMapToStrings(event.getBeforeValues()) : null);
        record.put("commitLsn", event.getTransaction().getCommitLsn());
        record.put("commitTime", event.getTransaction().getCommitTime().toEpochMilli());

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
            datumWriter.write(record, encoder);
            encoder.flush();
            return out.toByteArray();
        } catch (IOException e) {
            throw new SerializationException("Failed to serialize Avro record", e);
        }
    }

    @Override
    public String getFormatName() {
        return "avro";
    }

    @Override
    public String getFileExtension() {
        return ".avro";
    }

    private Map<String, String> convertMapToStrings(Map<String, Object> map) {
        return map.entrySet().stream()
            .collect(Collectors.toMap(
                Map.Entry::getKey,
                e -> String.valueOf(e.getValue())
            ));
    }
}
```

#### 3.4.4 多格式支持的输出处理器

```java
public class FileOutputHandler implements OutputHandler {

    private Path outputPath;
    private FileWriter fileWriter;
    private OutputFormatStrategy formatStrategy;

    // 格式策略注册表 (支持扩展)
    private static final Map<String, OutputFormatStrategy> FORMAT_STRATEGIES = new HashMap<>();

    static {
        FORMAT_STRATEGIES.put("json", new SimplifiedJsonFormatStrategy());
        FORMAT_STRATEGIES.put("avro", new AvroFormatStrategy());
        // 后续可添加更多格式
    }

    @Override
    public void initialize(OutputConfig config) {
        this.outputPath = Paths.get(config.getOutputPath());
        this.formatStrategy = FORMAT_STRATEGIES.get(config.getFormat());

        if (formatStrategy == null) {
            throw new OutputException("Unsupported format: " + config.getFormat());
        }

        // 创建输出目录
        if (!outputPath.getParent().exists()) {
            outputPath.getParent().toFile().mkdirs();
        }

        // 按日期创建文件
        String fileName = "cdc_changes_" + LocalDate.now() + formatStrategy.getFileExtension();
        this.fileWriter = new FileWriter(outputPath.resolve(fileName).toFile(), true);
    }

    @Override
    public void output(ChangeEvent event) throws OutputException {
        try {
            byte[] serialized = formatStrategy.serialize(event);
            if (formatStrategy.getFormatName().equals("json")) {
                fileWriter.write(new String(serialized, StandardCharsets.UTF_8) + "\n");
                fileWriter.flush();
            } else {
                // Avro 等二进制格式写入
                Files.write(outputPath.resolve(getCurrentFileName()), serialized,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            }
        } catch (IOException e) {
            throw new OutputException("Failed to write event to file", e);
        }
    }

    /**
     * 注册新的输出格式策略 (扩展点)
     */
    public static void registerFormatStrategy(String name, OutputFormatStrategy strategy) {
        FORMAT_STRATEGIES.put(name, strategy);
    }
}
```

### 3.5 Fault Tolerance Module (容错模块)

#### 3.5.1 Checkpoint Manager

```java
public class CheckpointManager {

    private final Path checkpointPath;
    private final Gson gson = new Gson();

    // 当前 checkpoint
    private Checkpoint currentCheckpoint;

    // checkpoint 文件路径
    private final String CHECKPOINT_FILE = "checkpoint.json";

    public CheckpointManager(Path checkpointPath) {
        this.checkpointPath = checkpointPath;
        loadCheckpoint();
    }

    /**
     * 加载保存的 checkpoint
     */
    private void loadCheckpoint() {
        Path file = checkpointPath.resolve(CHECKPOINT_FILE);
        if (file.toFile().exists()) {
            try {
                String content = Files.readString(file);
                currentCheckpoint = gson.fromJson(content, Checkpoint.class);
            } catch (IOException e) {
                log.warn("Failed to load checkpoint, starting from beginning");
                currentCheckpoint = null;
            }
        }
    }

    /**
     * 获取当前 checkpoint
     */
    public Checkpoint getCurrentCheckpoint() {
        return currentCheckpoint;
    }

    /**
     * 更新并保存 checkpoint
     */
    public void saveCheckpoint(Checkpoint checkpoint) throws CheckpointException {
        this.currentCheckpoint = checkpoint;

        try {
            Path file = checkpointPath.resolve(CHECKPOINT_FILE);
            String content = gson.toJson(checkpoint);
            Files.writeString(file, content);
        } catch (IOException e) {
            throw new CheckpointException("Failed to save checkpoint", e);
        }
    }

    /**
     * 定期保存 checkpoint (建议每处理1000条或每分钟保存一次)
     */
    public void periodicSave(Checkpoint checkpoint) {
        // 异步保存，避免阻塞消费线程
        CompletableFuture.runAsync(() -> {
            try {
                saveCheckpoint(checkpoint);
            } catch (CheckpointException e) {
                log.error("Failed to save checkpoint periodically", e);
            }
        });
    }
}

@Data
public class Checkpoint {
    private String sourceType;         // EVENT_HUBS / KAFKA
    private String sourceName;         // Event Hub name / Topic
    private String partitionId;        // 分区ID
    private long sequenceNumber;       // Event Hubs sequence number / Kafka offset
    private Instant enqueuedTime;      // 入队时间
    private Instant savedTime;         // 保存时间
}
```

#### 3.5.2 Error Handler (停止应用确保数据一致性)

**设计原则**：
- 遇到无法处理的错误时，立即停止应用程序
- 保存错误日志和最后成功的 checkpoint
- 等待人工处理后再从断点继续，确保数据一致性
- 不使用死信队列，避免数据丢失或顺序混乱

```java
public class ErrorHandler {

    private final Path errorLogPath;
    private final Path checkpointPath;

    // 最大重试次数
    private final int maxRetries = 3;

    // 重试间隔 (指数退避)
    private final Duration initialRetryDelay = Duration.ofSeconds(1);
    private final Duration maxRetryDelay = Duration.ofSeconds(30);

    // 应用停止标志
    private volatile boolean shouldStop = false;

    public ErrorHandler(Path basePath) {
        this.errorLogPath = basePath.resolve("errors");
        this.checkpointPath = basePath.resolve("checkpoint");

        errorLogPath.toFile().mkdirs();
    }

    /**
     * 处理错误消息
     * @return true 表示应继续处理，false 表示应停止应用
     */
    public boolean handleError(String rawMessage, Exception error,
                               Checkpoint lastCheckpoint, ConsumerService service) {
        // 1. 记录详细错误日志
        logError(rawMessage, error, lastCheckpoint);

        // 2. 判断是否可重试
        if (shouldRetry(error)) {
            boolean retrySuccess = retryWithBackoff(rawMessage);
            if (retrySuccess) {
                return true; // 重试成功，继续处理
            }
        }

        // 3. 无法恢复，停止应用
        stopApplication(service, rawMessage, error, lastCheckpoint);
        return false;
    }

    /**
     * 记录详细错误日志 (包含 checkpoint 信息便于恢复)
     */
    private void logError(String rawMessage, Exception error, Checkpoint checkpoint) {
        ErrorLogEntry logEntry = new ErrorLogEntry(
            Instant.now(),
            error.getClass().getSimpleName(),
            error.getMessage(),
            rawMessage,
            checkpoint,
            "Application stopped for manual intervention"
        );

        String fileName = "critical_errors_" + LocalDate.now() + ".json";
        try {
            String content = gson.toJson(logEntry) + "\n";
            Files.writeString(errorLogPath.resolve(fileName), content,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            log.error("Failed to write error log", e);
        }
    }

    /**
     * 指数退避重试
     */
    private boolean retryWithBackoff(String rawMessage) {
        for (int i = 0; i < maxRetries; i++) {
            Duration delay = calculateRetryDelay(i);
            try {
                Thread.sleep(delay.toMillis());
                // 重试解析
                CloudEventMessage parsed = parser.parse(rawMessage);
                if (parsed != null) {
                    return true; // 重试成功
                }
            } catch (Exception e) {
                log.warn("Retry {} failed: {}", i + 1, e.getMessage());
            }
        }
        return false; // 重试失败
    }

    private Duration calculateRetryDelay(int retryCount) {
        long delaySeconds = (long) Math.min(
            initialRetryDelay.getSeconds() * Math.pow(2, retryCount),
            maxRetryDelay.getSeconds()
        );
        return Duration.ofSeconds(delaySeconds);
    }

    /**
     * 停止应用程序
     */
    private void stopApplication(ConsumerService service, String rawMessage,
                                 Exception error, Checkpoint checkpoint) {
        shouldStop = true;

        // 1. 保存最后的 checkpoint
        saveLastCheckpoint(checkpoint);

        // 2. 记录停止原因
        logCritical("APPLICATION STOPPED due to unrecoverable error");
        logCritical("Error: " + error.getClass().getSimpleName() + " - " + error.getMessage());
        logCritical("Last checkpoint: " + checkpoint);
        logCritical("Failed message saved to: " + errorLogPath);
        logCritical("Please resolve the issue and restart the application");

        // 3. 保存失败消息到单独文件
        saveFailedMessage(rawMessage);

        // 4. 触发应用停止
        service.stop();
    }

    /**
     * 保存最后成功的 checkpoint
     */
    private void saveLastCheckpoint(Checkpoint checkpoint) {
        try {
            String fileName = "last_successful_checkpoint.json";
            Files.writeString(checkpointPath.resolve(fileName), gson.toJson(checkpoint));
        } catch (IOException e) {
            log.error("Failed to save last checkpoint", e);
        }
    }

    /**
     * 保存失败消息
     */
    private void saveFailedMessage(String rawMessage) {
        try {
            String fileName = "failed_message_" + Instant.now().toEpochMilli() + ".json";
            Files.writeString(errorLogPath.resolve(fileName), rawMessage);
        } catch (IOException e) {
            log.error("Failed to save failed message", e);
        }
    }

    /**
     * 检查是否应停止应用
     */
    public boolean shouldStopApplication() {
        return shouldStop;
    }

    /**
     * 记录关键日志 (同时写入文件和打印到控制台)
     */
    private void logCritical(String message) {
        log.error("CRITICAL: " + message);
        System.err.println("CRITICAL: " + message);

        try {
            String fileName = "critical_log_" + LocalDate.now() + ".log";
            Files.writeString(errorLogPath.resolve(fileName),
                "[" + Instant.now() + "] " + message + "\n",
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            // 最后手段
        }
    }
}

@Data
class ErrorLogEntry {
    private Instant timestamp;
    private String errorType;
    private String errorMessage;
    private String rawMessage;
    private Checkpoint lastCheckpoint;
    private String action;
}
```

**人工恢复流程**：

```
应用停止后的恢复流程:
│
│  1. 查看 critical_errors_*.json 文件
│     ├─ 确认错误类型和原因
│     └─ 查看最后成功的 checkpoint
│
│  2. 检查 failed_message_*.json 文件
│     ├─ 分析失败的消息内容
│     └─ 修复数据问题或代码问题
│
│  3. 决定处理方式:
│     ├─ 修复后重新启动 (从头开始)
│     ├─ 手动处理失败消息后继续 (从 checkpoint 继续)
│     └─ 调整配置后继续
│
│  4. 删除错误文件 (可选)
│     ├─ 删除 failed_message_*.json
│     └─ 重命名 critical_errors_*.json 为 .processed
│
│  5. 重启应用
│     ├─ 应用自动从 last_successful_checkpoint.json 恢复
│     └─ 继续消费后续消息
│
▼  数据一致性得到保证
```
```

### 3.6 多线程消费设计 (高吞吐支持)

#### 3.6.1 并行消费架构

```
并行消费架构:
┌─────────────────────────────────────────────────────────────────────────┐
│                         ParallelConsumerManager                          │
│                                                                         │
│  ┌─────────────────────────────────────────────────────────────────┐   │
│  │                      Coordinator Thread                          │   │
│  │  - 分配分区给 Worker                                              │   │
│  │  - 监控 Worker 状态                                               │   │
│  │  - 处理负载均衡                                                   │   │
│  │  - 统一的 Checkpoint 管理                                        │   │
│  └─────────────────────────────────────────────────────────────────┘   │
│                                      │                                  │
│            ┌─────────────────────────┼─────────────────────────┐       │
│            │                         │                         │       │
│            ▼                         ▼                         ▼       │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐       │
│  │   Worker-1      │  │   Worker-2      │  │   Worker-3      │       │
│  │   Partition-0   │  │   Partition-1   │  │   Partition-2   │       │
│  │                 │  │                 │  │                 │       │
│  │  ┌───────────┐  │  │  ┌───────────┐  │  │  ┌───────────┐  │       │
│  │  │ Parser    │  │  │  │ Parser    │  │  │  │ Parser    │  │       │
│  │  └───────────┘  │  │  └───────────┘  │  │  └───────────┘  │       │
│  │  ┌───────────┐  │  │  ┌───────────┐  │  │  ┌───────────┐  │       │
│  │  │ Output    │  │  │  │ Output    │  │  │  │ Output    │  │       │
│  │  │ Handler   │  │  │  │ Handler   │  │  │  │ Handler   │  │       │
│  │  └───────────┘  │  │  └───────────┘  │  │  └───────────┘  │       │
│  │                 │  │                 │  │                 │       │
│  │  Local Queue    │  │  Local Queue    │  │  Local Queue    │       │
│  │  (待处理消息)   │  │  (待处理消息)   │  │  (待处理消息)   │       │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘       │
│            │                         │                         │       │
│            └─────────────────────────┼─────────────────────────┘       │
│                                      │                                  │
│                                      ▼                                  │
│  ┌─────────────────────────────────────────────────────────────────┐   │
│  │                      Shared Output Queue                         │   │
│  │                      (批量写入缓冲区)                             │   │
│  └─────────────────────────────────────────────────────────────────┘   │
│                                      │                                  │
│                                      ▼                                  │
│  ┌─────────────────────────────────────────────────────────────────┐   │
│  │                      Batch Output Writer                         │   │
│  │                      (批量写入文件)                               │   │
│  └─────────────────────────────────────────────────────────────────┘   │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘
```

#### 3.6.2 ParallelConsumerManager 实现

```java
public class ParallelConsumerManager {

    private final int workerCount;
    private final ExecutorService workerPool;
    private final List<ConsumerWorker> workers;
    private final SharedOutputQueue outputQueue;
    private final BatchOutputWriter batchWriter;
    private final CheckpointManager checkpointManager;
    private final CoordinatorThread coordinator;

    // 配置参数
    private static final int DEFAULT_WORKER_COUNT = 4;
    private static final int QUEUE_CAPACITY = 5000;
    private static final int BATCH_SIZE = 100;
    private static final Duration BATCH_INTERVAL = Duration.ofSeconds(1);

    public ParallelConsumerManager(CesStreamConfig config) {
        // Worker 数量根据 CPU 核数自动调整
        this.workerCount = Math.min(
            config.getParallelism() > 0 ? config.getParallelism() : DEFAULT_WORKER_COUNT,
            Runtime.getRuntime().availableProcessors()
        );

        this.workerPool = Executors.newFixedThreadPool(workerCount + 2); // +2 for coordinator and batch writer
        this.workers = new ArrayList<>(workerCount);
        this.outputQueue = new SharedOutputQueue(QUEUE_CAPACITY);
        this.batchWriter = new BatchOutputWriter(outputQueue, BATCH_SIZE, BATCH_INTERVAL);
        this.checkpointManager = new CheckpointManager(Paths.get(config.getOutput().getOutputPath()));
        this.coordinator = new CoordinatorThread(workers, checkpointManager);
    }

    /**
     * 启动并行消费
     */
    public void start(SourceConnector connector, CloudEventParser parser) {
        // 1. 获取分区信息
        List<String> partitions = connector.getPartitions();

        // 2. 分配分区给 Worker
        assignPartitions(partitions);

        // 3. 启动 Coordinator
        workerPool.submit(coordinator);

        // 4. 启动所有 Worker
        for (ConsumerWorker worker : workers) {
            workerPool.submit(worker);
        }

        // 5. 启动批量写入器
        workerPool.submit(batchWriter);

        log.info("Started {} consumer workers for {} partitions", workerCount, partitions.size());
    }

    /**
     * 分配分区给 Worker (负载均衡)
     */
    private void assignPartitions(List<String> partitions) {
        int partitionCount = partitions.size();
        int partitionsPerWorker = partitionCount / workerCount;

        for (int i = 0; i < workerCount; i++) {
            int startIdx = i * partitionsPerWorker;
            int endIdx = (i == workerCount - 1) ? partitionCount : startIdx + partitionsPerWorker;

            List<String> workerPartitions = partitions.subList(startIdx, endIdx);

            ConsumerWorker worker = new ConsumerWorker(
                i,
                workerPartitions,
                outputQueue,
                checkpointManager.createLocalCheckpoint(i)
            );
            workers.add(worker);
        }
    }

    /**
     * 停止并行消费
     */
    public void stop() {
        // 1. 停止 Coordinator
        coordinator.stop();

        // 2. 停止所有 Worker
        for (ConsumerWorker worker : workers) {
            worker.stop();
        }

        // 3. 停止批量写入器
        batchWriter.stop();

        // 4. 关闭线程池
        workerPool.shutdown();
        try {
            workerPool.awaitTermination(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            workerPool.shutdownNow();
        }

        // 5. 保存最终 Checkpoint
        checkpointManager.saveAllCheckpoints();

        log.info("Parallel consumer stopped");
    }
}
```

#### 3.6.3 ConsumerWorker 实现

```java
public class ConsumerWorker implements Runnable {

    private final int workerId;
    private final List<String> partitions;
    private final SharedOutputQueue outputQueue;
    private final LocalCheckpoint localCheckpoint;

    private volatile boolean running = true;
    private final BlockingQueue<Message> localQueue = new LinkedBlockingQueue<>(1000);

    private final CloudEventParser parser = new CloudEventParser();

    public ConsumerWorker(int workerId, List<String> partitions,
                          SharedOutputQueue outputQueue, LocalCheckpoint checkpoint) {
        this.workerId = workerId;
        this.partitions = partitions;
        this.outputQueue = outputQueue;
        this.localCheckpoint = checkpoint;
    }

    @Override
    public void run() {
        while (running) {
            try {
                // 1. 从本地队列获取消息
                Message message = localQueue.poll(100, TimeUnit.MILLISECONDS);
                if (message == null) continue;

                // 2. 解析消息
                CloudEventMessage cloudEvent = parser.parse(message.getRawContent());
                if (cloudEvent == null) continue; // 拆分消息未完成

                // 3. 转换为 ChangeEvent
                ChangeEvent changeEvent = convertToChangeEvent(cloudEvent);

                // 4. 放入共享输出队列
                outputQueue.put(changeEvent);

                // 5. 更新本地 checkpoint
                localCheckpoint.update(message.getSequenceNumber(), message.getEnqueuedTime());

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (ParseException e) {
                log.error("Worker {} parse error", workerId, e);
                // 根据错误处理策略，可能需要停止
            }
        }
    }

    /**
     * 接收消息 (由 Connector 调用)
     */
    public void receiveMessage(Message message) {
        try {
            localQueue.put(message);
        } catch (InterruptedException e) {
            log.warn("Worker {} queue full, message dropped", workerId);
        }
    }

    /**
     * 停止 Worker
     */
    public void stop() {
        running = false;
    }

    /**
     * 获取 Worker 统计信息
     */
    public WorkerStats getStats() {
        return new WorkerStats(
            workerId,
            partitions,
            localQueue.size(),
            localCheckpoint.getCurrentSequenceNumber(),
            localCheckpoint.getProcessedCount()
        );
    }
}
```

#### 3.6.4 批量写入器实现

```java
public class BatchOutputWriter implements Runnable {

    private final SharedOutputQueue inputQueue;
    private final OutputHandler outputHandler;
    private final int batchSize;
    private final Duration batchInterval;

    private volatile boolean running = true;
    private final List<ChangeEvent> batchBuffer = new ArrayList<>();

    public BatchOutputWriter(SharedOutputQueue inputQueue, int batchSize, Duration batchInterval) {
        this.inputQueue = inputQueue;
        this.outputHandler = new FileOutputHandler();
        this.batchSize = batchSize;
        this.batchInterval = batchInterval;
    }

    @Override
    public void run() {
        Instant lastWriteTime = Instant.now();

        while (running) {
            try {
                // 1. 从队列获取事件
                ChangeEvent event = inputQueue.poll(50, TimeUnit.MILLISECONDS);

                if (event != null) {
                    batchBuffer.add(event);
                }

                // 2. 判断是否需要写入
                boolean shouldWrite = batchBuffer.size() >= batchSize ||
                    Instant.now().isAfter(lastWriteTime.plus(batchInterval));

                if (shouldWrite && !batchBuffer.isEmpty()) {
                    // 3. 批量写入
                    outputHandler.outputBatch(new ArrayList<>(batchBuffer));
                    batchBuffer.clear();
                    lastWriteTime = Instant.now();
                }

            } catch (InterruptedException e) {
                // 最后一次写入
                if (!batchBuffer.isEmpty()) {
                    outputHandler.outputBatch(batchBuffer);
                }
                Thread.currentThread().interrupt();
                break;
            } catch (OutputException e) {
                log.error("Batch write failed", e);
                // 根据错误策略处理
            }
        }
    }

    public void stop() {
        running = false;
    }
}
```

#### 3.6.5 共享输出队列实现

```java
public class SharedOutputQueue {

    private final BlockingQueue<ChangeEvent> queue;

    public SharedOutputQueue(int capacity) {
        this.queue = new LinkedBlockingQueue<>(capacity);
    }

    /**
     * 放入事件 (Worker 调用)
     */
    public void put(ChangeEvent event) throws InterruptedException {
        queue.put(event);
    }

    /**
     * 取出事件 (BatchWriter 调用)
     */
    public ChangeEvent poll(long timeout, TimeUnit unit) throws InterruptedException {
        return queue.poll(timeout, unit);
    }

    /**
     * 批量取出事件
     */
    public List<ChangeEvent> drainBatch(int maxBatchSize) {
        List<ChangeEvent> batch = new ArrayList<>(maxBatchSize);
        queue.drainTo(batch, maxBatchSize);
        return batch;
    }

    /**
     * 获取队列大小
     */
    public int size() {
        return queue.size();
    }

    /**
     * 检查队列是否满
     */
    public boolean isFull() {
        return queue.remainingCapacity() == 0;
    }
}
```

#### 3.6.6 配置扩展

```java
@Data
public class CesStreamConfig {
    // ... 其他配置 ...

    // 并行消费配置
    private ParallelismConfig parallelism;
}

@Data
public class ParallelismConfig {
    private int workerCount = 4;           // Worker 数量
    private int localQueueSize = 1000;     // 每个 Worker 的本地队列大小
    private int sharedQueueSize = 5000;    // 共享输出队列大小
    private int batchSize = 100;           // 批量写入大小
    private Duration batchInterval = Duration.ofSeconds(1); // 批量写入间隔
}
```

#### 3.6.7 YAML 配置示例

```yaml
# cdc-consumer-config.yml
sourceDatabase:
  host: your-server.database.windows.net
  port: 1433
  database: your_database
  username: your_user
  password: ${DB_PASSWORD}  # 环境变量
  authType: SQL_AUTH

messageSystem:
  type: EVENT_HUBS
  namespace: your-namespace.servicebus.windows.net
  eventHubName: cdc-events
  consumerGroup: $Default
  auth:
    type: MANAGED_IDENTITY

tables:
  - schema: dbo
    tableName: Orders
  - schema: dbo
    tableName: Customers

output:
  type: FILE
  outputPath: ./output
  format: json  # json 或 avro

parallelism:
  workerCount: 4
  localQueueSize: 1000
  sharedQueueSize: 5000
  batchSize: 100
  batchInterval: 1s
```

---

## 4. 项目结构

### 4.1 Maven 项目目录结构

```
cdc-stream-consumer/
├── pom.xml
├── src/
│   ├── main/
│   │   ├── java/
│   │   │   └── com/example/cdc/
│   │   │       ├── config/                    # 配置模块
│   │   │       │   ├── CesStreamConfig.java
│   │   │       │   ├── SourceDatabaseConfig.java
│   │   │       │   ├── MessageSystemConfig.java
│   │   │       │   ├── TableCaptureConfig.java
│   │   │       │   ├── OutputConfig.java
│   │   │       │   └── AuthenticationConfig.java
│   │   │       ├── configurator/              # CES 自动配置
│   │   │       │   ├── CesConfigurator.java
│   │   │       │   ├── CesSqlExecutor.java
│   │   │       │   ├── AzureSqlClient.java
│   │   │       │   └── StreamValidator.java
│   │   │       ├── connector/                 # 数据源连接器
│   │   │       │   ├── SourceConnector.java   # 接口
│   │   │       │   ├── EventHubsConnector.java
│   │   │       │   ├── KafkaConnector.java
│   │   │       │   └── MessageListener.java
│   │   │       ├── parser/                    # 解析模块
│   │   │       │   ├── CloudEventParser.java
│   │   │       │   ├── CloudEventMessage.java
│   │   │       │   ├── ChangeEventData.java
│   │   │       │   ├── EventSource.java
│   │   │       │   ├── EventRow.java
│   │   │       │   ├── OperationType.java
│   │   │       │   ├── SplitAssembler.java
│   │   │       │   └── ChangeEvent.java
│   │   │       ├── output/                    # 输出模块
│   │   │       │   ├── OutputHandler.java     # 接口
│   │   │       │   ├── FileOutputHandler.java
│   │   │       │   ├── QueueOutputHandler.java
│   │   │       │   └── LogOutputHandler.java
│   │   │       ├── faulttolerance/            # 容错模块
│   │   │       │   ├── CheckpointManager.java
│   │   │       │   ├── Checkpoint.java
│   │   │       │   ├── ErrorHandler.java
│   │   │       │   └── RetryManager.java
│   │   │       ├── service/                   # 主服务
│   │   │       │   ├── CdcConsumerService.java
│   │   │       │   └── ConfigurationService.java
│   │   │       └── util/                      # 工具类
│   │   │           ├── JsonUtils.java
│   │   │           ├── InstantDeserializer.java
│   │   │           └── OperationTypeDeserializer.java
│   │   └── resources/
│   │       ├── application.yml
│   │       └── logback.xml
│   └── test/
│       ├── java/
│       │   └── com/example/cdc/
│       │       ├── parser/
│       │       │   ├── CloudEventParserTest.java
│       │       │   └── SplitAssemblerTest.java
│       │       ├── connector/
│       │       │   ├── EventHubsConnectorTest.java
│       │       │   └── KafkaConnectorTest.java
│       │       └── faulttolerance/
│       │           ├── CheckpointManagerTest.java
│       │           └── ErrorHandlerTest.java
│       └── resources/
│           ├── sample_messages/
│           │   ├── insert_message.json
│           │   ├── update_message.json
│           │   ├── delete_message.json
│           │   └── split_messages.json
└── docs/
    └── design/
        └── cdc_stream_consumer_design.md
```

### 4.2 Maven 依赖配置

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <groupId>com.example</groupId>
    <artifactId>cdc-stream-consumer</artifactId>
    <version>1.0.0-SNAPSHOT</version>
    <packaging>jar</packaging>

    <properties>
        <java.version>17</java.version>
        <maven.compiler.source>17</maven.compiler.source>
        <maven.compiler.target>17</maven.compiler.target>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
    </properties>

    <dependencies>
        <!-- Azure Event Hubs SDK -->
        <dependency>
            <groupId>com.azure</groupId>
            <artifactId>azure-messaging-eventhubs</artifactId>
            <version>5.18.0</version>
        </dependency>

        <!-- Azure Identity (Managed Identity) -->
        <dependency>
            <groupId>com.azure</groupId>
            <artifactId>azure-identity</artifactId>
            <version>1.11.0</version>
        </dependency>

        <!-- Kafka Client -->
        <dependency>
            <groupId>org.apache.kafka</groupId>
            <artifactId>kafka-clients</artifactId>
            <version>3.7.0</version>
        </dependency>

        <!-- SQL Server JDBC -->
        <dependency>
            <groupId>com.microsoft.sqlserver</groupId>
            <artifactId>mssql-jdbc</artifactId>
            <version>12.6.0.jre11</version>
        </dependency>

        <!-- JSON Processing -->
        <dependency>
            <groupId>com.google.code.gson</groupId>
            <artifactId>gson</artifactId>
            <version>2.10.1</version>
        </dependency>

        <!-- Lombok -->
        <dependency>
            <groupId>org.projectlombok</groupId>
            <artifactId>lombok</artifactId>
            <version>1.18.30</version>
            <scope>provided</scope>
        </dependency>

        <!-- Logging -->
        <dependency>
            <groupId>ch.qos.logback</groupId>
            <artifactId>logback-classic</artifactId>
            <version>1.4.14</version>
        </dependency>

        <!-- Testing -->
        <dependency>
            <groupId>org.junit.jupiter</groupId>
            <artifactId>junit-jupiter</artifactId>
            <version>5.10.2</version>
            <scope>test</scope>
        </dependency>

        <dependency>
            <groupId>org.mockito</groupId>
            <artifactId>mockito-core</artifactId>
            <version>5.11.0</version>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-compiler-plugin</artifactId>
                <version>3.12.1</version>
                <configuration>
                    <source>17</source>
                    <target>17</target>
                </configuration>
            </plugin>

            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-surefire-plugin</artifactId>
                <version>3.2.5</version>
            </plugin>
        </plugins>
    </build>
</project>
```

---

## 5. 主服务流程

### 5.1 CdcConsumerService

```java
@Service
public class CdcConsumerService {

    private final SourceConnector connector;
    private final CloudEventParser parser;
    private final OutputHandler outputHandler;
    private final CheckpointManager checkpointManager;
    private final ErrorHandler errorHandler;

    private volatile boolean running = false;

    public CdcConsumerService(CesStreamConfig config) {
        // 初始化各组件
        this.connector = createConnector(config.getMessageSystem());
        this.parser = new CloudEventParser();
        this.outputHandler = createOutputHandler(config.getOutput());
        this.checkpointManager = new CheckpointManager(Paths.get(config.getOutput().getOutputPath()));
        this.errorHandler = new ErrorHandler(Paths.get(config.getOutput().getOutputPath()));
    }

    /**
     * 启动消费服务
     */
    public void start() {
        running = true;

        // 检查是否有保存的 checkpoint
        Checkpoint savedCheckpoint = checkpointManager.getCurrentCheckpoint();
        if (savedCheckpoint != null) {
            log.info("Resuming from checkpoint: {}", savedCheckpoint);
            connector.seekToCheckpoint(savedCheckpoint);
        }

        // 开始消费
        connector.startConsuming(new MessageListener() {
            @Override
            public void onMessage(Message message) {
                processMessage(message);
            }

            @Override
            public void onError(Exception error) {
                errorHandler.handleError(message.getRawContent(), error, this);
            }
        });

        log.info("CDC Consumer Service started");
    }

    /**
     * 处理单条消息
     */
    private void processMessage(Message message) {
        try {
            // 1. 解析 CloudEvents
            CloudEventMessage cloudEvent = parser.parse(message.getRawContent());

            if (cloudEvent == null) {
                // 消息拆分未完成，等待后续分段
                return;
            }

            // 2. 转换为 ChangeEvent
            ChangeEvent changeEvent = convertToChangeEvent(cloudEvent);

            // 3. 输出
            outputHandler.output(changeEvent);

            // 4. 更新 checkpoint
            Checkpoint checkpoint = new Checkpoint(
                connector.getSourceType(),
                connector.getSourceName(),
                message.getPartitionId(),
                message.getSequenceNumber(),
                message.getEnqueuedTime(),
                Instant.now()
            );
            checkpointManager.periodicSave(checkpoint);

        } catch (ParseException e) {
            log.error("Failed to parse message", e);
            errorHandler.handleError(message.getRawContent(), e, null);
        } catch (OutputException e) {
            log.error("Failed to output event", e);
            errorHandler.handleError(message.getRawContent(), e, null);
        }
    }

    /**
     * 停止消费服务
     */
    public void stop() {
        running = false;
        connector.stopConsuming();

        // 保存最终 checkpoint
        try {
            checkpointManager.saveCheckpoint(connector.getCurrentCheckpoint());
        } catch (CheckpointException e) {
            log.error("Failed to save final checkpoint", e);
        }

        connector.close();
        outputHandler.close();

        log.info("CDC Consumer Service stopped");
    }

    /**
     * 转换 CloudEventMessage 为 ChangeEvent
     */
    private ChangeEvent convertToChangeEvent(CloudEventMessage cloudEvent) {
        ChangeEvent event = new ChangeEvent();
        event.setEventId(cloudEvent.getId());
        event.setEventTime(cloudEvent.getTime());
        event.setOperation(cloudEvent.getOperation());

        EventSource source = cloudEvent.getData().getEventsource();
        event.setDatabase(source.getDb());
        event.setSchema(source.getSchema());
        event.setTableName(source.getTbl());

        // 转换列元数据
        Map<String, ColumnMetaData> columns = new HashMap<>();
        for (ColumnInfo col : source.getCols()) {
            columns.put(col.getName(), new ColumnMetaData(col.getName(), col.getType(), col.getIndex()));
        }
        event.setColumns(columns);

        // 转换主键
        Map<String, Object> primaryKey = new HashMap<>();
        for (PrimaryKeyInfo pk : source.getPkkey()) {
            primaryKey.put(pk.getColumnname(), pk.getValue());
        }
        event.setPrimaryKey(primaryKey);

        // 设置变更前后值
        event.setBeforeValues(cloudEvent.getData().getEventrow().getOld());
        event.setAfterValues(cloudEvent.getData().getEventrow().getCurrent());

        return event;
    }
}
```

---

## 6. 验证方案

### 6.1 单元测试

| 测试类 | 测试内容 |
|--------|---------|
| CloudEventParserTest | 解析 INSERT/UPDATE/DELETE 消息 |
| SplitAssemblerTest | 大消息拆分重组逻辑 |
| EventHubsConnectorTest | Event Hubs 连接和消费 |
| KafkaConnectorTest | Kafka 连接和消费 |
| CheckpointManagerTest | checkpoint 保存和加载 |
| ErrorHandlerTest | 错误处理和重试 |

### 6.2 集成测试

1. 使用 Azure SQL Database 创建测试表
2. 配置 CES 推送到 Event Hubs
3. 启动 Consumer 消费变更事件
4. 验证输出文件内容正确

### 6.3 测试消息样本

测试资源目录下准备以下样本消息：
- `insert_message.json` - INSERT 操作样本
- `update_message.json` - UPDATE 操作样本
- `delete_message.json` - DELETE 操作样本
- `split_messages.json` - 大消息拆分样本

---

## 7. 用户确认结果

| 问题 | 用户选择 | 设计影响 |
|------|---------|---------|
| **输出格式** | JSON + Avro，支持扩展 | 采用策略模式，JSON 格式简化转换 |
| **配置方式** | YAML 配置文件 | 配置类 + YAML 加载器 |
| **吞吐量** | 高吞吐 (>10000) | 多线程消费 + 批量写入设计 |
| **错误处理** | 停止应用等待人工处理 | 不使用死信队列，确保数据一致性 |

---

## 8. 实现步骤规划

### Phase 1: 核心框架 (1-2周)

| 步骤 | 任务 | 交付物 |
|------|------|--------|
| 1.1 | 创建项目结构和 Maven 配置 | 项目骨架 |
| 1.2 | 实现配置模块 (Config 类 + YAML 加载) | CesStreamConfig |
| 1.3 | 实现 CES 自动配置模块 | CesConfigurator |
| 1.4 | 实现 Source Connector 接口 | SourceConnector.java |
| 1.5 | 实现 Event Hubs Connector | EventHubsConnector.java |

### Phase 2: 解析和输出 (1-2周)

| 步骤 | 任务 | 交付物 |
|------|------|--------|
| 2.1 | 实现 CloudEvents 解析器 | CloudEventParser.java |
| 2.2 | 实现消息拆分重组器 | SplitAssembler.java |
| 2.3 | 实现输出格式策略接口 | OutputFormatStrategy.java |
| 2.4 | 实现简化 JSON 格式策略 | SimplifiedJsonFormatStrategy.java |
| 2.5 | 实现 Avro 格式策略 | AvroFormatStrategy.java |
| 2.6 | 实现文件输出处理器 | FileOutputHandler.java |

### Phase 3: 容错和并行 (1-2周)

| 步骤 | 任务 | 交付物 |
|------|------|--------|
| 3.1 | 实现 Checkpoint Manager | CheckpointManager.java |
| 3.2 | 实现 Error Handler (停止策略) | ErrorHandler.java |
| 3.3 | 实现并行消费管理器 | ParallelConsumerManager.java |
| 3.4 | 实现 Consumer Worker | ConsumerWorker.java |
| 3.5 | 实现批量写入器 | BatchOutputWriter.java |
| 3.6 | 实现 Kafka Connector | KafkaConnector.java |

### Phase 4: 测试和文档 (1周)

| 步骤 | 任务 | 交付物 |
|------|------|--------|
| 4.1 | 单元测试 (Parser, Connector) | 测试覆盖率 >80% |
| 4.2 | 集成测试 (端到端消费流程) | IntegrationTest.java |
| 4.3 | 用户文档和使用指南 | README.md |
| 4.4 | 配置示例和模板 | config-templates/ |

---

## 9. 验证方案

### 9.1 单元测试

| 测试类 | 测试内容 |
|--------|---------|
| CloudEventParserTest | 解析 INSERT/UPDATE/DELETE 消息 |
| SplitAssemblerTest | 大消息拆分重组逻辑 |
| SimplifiedJsonFormatStrategyTest | JSON 格式简化转换 |
| AvroFormatStrategyTest | Avro 序列化正确性 |
| EventHubsConnectorTest | Event Hubs 连接和消费 |
| KafkaConnectorTest | Kafka 连接和消费 |
| CheckpointManagerTest | checkpoint 保存和加载 |
| ErrorHandlerTest | 错误处理和停止逻辑 |
| ParallelConsumerManagerTest | 并行消费正确性 |

### 9.2 集成测试

1. 使用 Azure SQL Database 创建测试表
2. 配置 CES 推送到 Event Hubs
3. 启动 Consumer 消费变更事件
4. 验证输出文件内容正确（JSON 和 Avro 格式）
5. 测试断点续传：停止后重启，验证从 checkpoint 继续
6. 测试错误处理：模拟解析错误，验证应用正确停止

### 9.3 性能测试

1. 高并发场景：10000+ events/s
2. 验证多线程消费吞吐量
3. 验证批量写入性能
4. 内存使用监控

---

## 10. 关键文件清单

| 文件路径 | 说明 |
|----------|------|
| `src/main/java/com/example/cdc/config/CesStreamConfig.java` | 主配置类 |
| `src/main/java/com/example/cdc/configurator/CesConfigurator.java` | CES 自动配置 |
| `src/main/java/com/example/cdc/connector/SourceConnector.java` | 连接器接口 |
| `src/main/java/com/example/cdc/connector/EventHubsConnector.java` | Event Hubs 实现 |
| `src/main/java/com/example/cdc/connector/KafkaConnector.java` | Kafka 实现 |
| `src/main/java/com/example/cdc/parser/CloudEventParser.java` | CloudEvents 解析 |
| `src/main/java/com/example/cdc/parser/SplitAssembler.java` | 消息拆分重组 |
| `src/main/java/com/example/cdc/output/OutputFormatStrategy.java` | 输出格式策略接口 |
| `src/main/java/com/example/cdc/output/SimplifiedJsonFormatStrategy.java` | 简化 JSON 格式 |
| `src/main/java/com/example/cdc/output/AvroFormatStrategy.java` | Avro 格式 |
| `src/main/java/com/example/cdc/faulttolerance/CheckpointManager.java` | Checkpoint 管理 |
| `src/main/java/com/example/cdc/faulttolerance/ErrorHandler.java` | 错误处理（停止策略） |
| `src/main/java/com/example/cdc/parallel/ParallelConsumerManager.java` | 并行消费管理 |
| `src/main/java/com/example/cdc/parallel/ConsumerWorker.java` | 消费 Worker |
| `src/main/java/com/example/cdc/parallel/BatchOutputWriter.java` | 批量写入 |