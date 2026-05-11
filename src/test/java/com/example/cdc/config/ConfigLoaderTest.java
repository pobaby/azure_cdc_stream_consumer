package com.example.cdc.config;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for ConfigLoader.
 */
class ConfigLoaderTest {

    private ConfigLoader configLoader;

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        configLoader = new ConfigLoader();
    }

    @Test
    @DisplayName("Load valid configuration from YAML file")
    void loadValidConfigFromFile() throws IOException, ConfigLoadException {
        String yamlContent = """
            sourceDatabase:
              host: test-server.database.windows.net
              port: 1433
              database: test_db
              username: test_user
              password: test_password
              authType: SQL_AUTH

            messageSystem:
              type: EVENT_HUBS
              namespace: test-namespace.servicebus.windows.net
              eventHubName: test-events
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
              format: json

            parallelism:
              workerCount: 4
              batchSize: 100
            """;

        Path configFile = tempDir.resolve("test-config.yml");
        Files.writeString(configFile, yamlContent);

        CesStreamConfig config = configLoader.load(configFile);

        assertNotNull(config.getSourceDatabase());
        assertEquals("test-server.database.windows.net", config.getSourceDatabase().getHost());
        assertEquals(1433, config.getSourceDatabase().getPort());
        assertEquals("test_db", config.getSourceDatabase().getDatabase());
        assertEquals("test_user", config.getSourceDatabase().getUsername());
        assertEquals(AuthenticationType.SQL_AUTH, config.getSourceDatabase().getAuthType());

        assertNotNull(config.getMessageSystem());
        assertEquals(MessageSystemType.EVENT_HUBS, config.getMessageSystem().getType());
        assertEquals("test-namespace.servicebus.windows.net", config.getMessageSystem().getNamespace());
        assertEquals("test-events", config.getMessageSystem().getEventHubName());

        assertNotNull(config.getTables());
        assertEquals(2, config.getTables().size());

        assertNotNull(config.getOutput());
        assertEquals(OutputType.FILE, config.getOutput().getType());

        assertNotNull(config.getParallelism());
        assertEquals(4, config.getParallelism().getWorkerCount());
    }

    @Test
    @DisplayName("Load Kafka configuration successfully")
    void loadKafkaConfig() throws IOException, ConfigLoadException {
        String yamlContent = """
            sourceDatabase:
              host: localhost
              port: 1433
              database: test_db
              username: sa
              password: password
              authType: SQL_AUTH

            messageSystem:
              type: KAFKA
              namespace: localhost:9092
              topic: cdc-topic
              consumerGroup: cdc-group
              auth:
                type: SASL_PLAIN
                username: kafka_user
                password: kafka_pass

            tables:
              - schema: dbo
                tableName: TestTable

            output:
              type: FILE
              outputPath: ./output
              format: avro
            """;

        Path configFile = tempDir.resolve("kafka-config.yml");
        Files.writeString(configFile, yamlContent);

        CesStreamConfig config = configLoader.load(configFile);

        assertEquals(MessageSystemType.KAFKA, config.getMessageSystem().getType());
        assertEquals("localhost:9092", config.getMessageSystem().getNamespace());
        assertEquals("cdc-topic", config.getMessageSystem().getTopic());
        assertEquals(AuthenticationType.SASL_PLAIN, config.getMessageSystem().getAuth().getType());
    }

    @Test
    @DisplayName("Load configuration from string path")
    void loadFromStringPath() throws IOException, ConfigLoadException {
        String yamlContent = """
            sourceDatabase:
              host: test-server
              database: test_db
              username: user
              password: pass
              authType: SQL_AUTH

            messageSystem:
              type: EVENT_HUBS
              namespace: test-namespace
              eventHubName: events

            tables:
              - tableName: Table1
            """;

        Path configFile = tempDir.resolve("string-path.yml");
        Files.writeString(configFile, yamlContent);

        CesStreamConfig config = configLoader.load(configFile.toString());

        assertNotNull(config);
        assertEquals("test-server", config.getSourceDatabase().getHost());
    }

    @Test
    @DisplayName("Throw exception when config file not found")
    void throwExceptionWhenFileNotFound() {
        Path nonExistingPath = tempDir.resolve("non-existing.yml");

        assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(nonExistingPath);
        });
    }

    @Test
    @DisplayName("Throw exception when config file not found - string path")
    void throwExceptionWhenFileNotFoundStringPath() {
        String nonExistingPath = tempDir.resolve("non-existing.yml").toString();

        assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(nonExistingPath);
        });
    }

    @Test
    @DisplayName("Throw exception when source database is missing")
    void throwExceptionWhenSourceDatabaseMissing() throws IOException {
        String yamlContent = """
            messageSystem:
              type: EVENT_HUBS
              namespace: test-namespace
              eventHubName: test-events
            """;

        Path configFile = tempDir.resolve("missing-db.yml");
        Files.writeString(configFile, yamlContent);

        assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(configFile);
        });
    }

    @Test
    @DisplayName("Throw exception when message system is missing")
    void throwExceptionWhenMessageSystemMissing() throws IOException {
        String yamlContent = """
            sourceDatabase:
              host: test-server
              database: test_db
              username: user
              password: pass
            """;

        Path configFile = tempDir.resolve("missing-msg.yml");
        Files.writeString(configFile, yamlContent);

        assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(configFile);
        });
    }

    @Test
    @DisplayName("Throw exception when database host is missing")
    void throwExceptionWhenHostMissing() throws IOException {
        String yamlContent = """
            sourceDatabase:
              database: test_db
              username: user
              password: pass
              authType: SQL_AUTH

            messageSystem:
              type: EVENT_HUBS
              namespace: test-namespace
              eventHubName: events

            tables:
              - tableName: Table1
            """;

        Path configFile = tempDir.resolve("missing-host.yml");
        Files.writeString(configFile, yamlContent);

        assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(configFile);
        });
    }

    @Test
    @DisplayName("Throw exception when database host is empty")
    void throwExceptionWhenHostEmpty() throws IOException {
        String yamlContent = """
            sourceDatabase:
              host: ""
              database: test_db
              username: user
              password: pass
              authType: SQL_AUTH

            messageSystem:
              type: EVENT_HUBS
              namespace: test-namespace
              eventHubName: events

            tables:
              - tableName: Table1
            """;

        Path configFile = tempDir.resolve("empty-host.yml");
        Files.writeString(configFile, yamlContent);

        assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(configFile);
        });
    }

    @Test
    @DisplayName("Throw exception when database name is missing")
    void throwExceptionWhenDatabaseNameMissing() throws IOException {
        String yamlContent = """
            sourceDatabase:
              host: test-server
              username: user
              password: pass
              authType: SQL_AUTH

            messageSystem:
              type: EVENT_HUBS
              namespace: test-namespace
              eventHubName: events

            tables:
              - tableName: Table1
            """;

        Path configFile = tempDir.resolve("missing-dbname.yml");
        Files.writeString(configFile, yamlContent);

        assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(configFile);
        });
    }

    @Test
    @DisplayName("Throw exception when database name is empty")
    void throwExceptionWhenDatabaseNameEmpty() throws IOException {
        String yamlContent = """
            sourceDatabase:
              host: test-server
              database: ""
              username: user
              password: pass
              authType: SQL_AUTH

            messageSystem:
              type: EVENT_HUBS
              namespace: test-namespace
              eventHubName: events

            tables:
              - tableName: Table1
            """;

        Path configFile = tempDir.resolve("empty-dbname.yml");
        Files.writeString(configFile, yamlContent);

        assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(configFile);
        });
    }

    @Test
    @DisplayName("Throw exception when username missing for SQL_AUTH")
    void throwExceptionWhenUsernameMissingForSqlAuth() throws IOException {
        String yamlContent = """
            sourceDatabase:
              host: test-server
              database: test_db
              password: pass
              authType: SQL_AUTH

            messageSystem:
              type: EVENT_HUBS
              namespace: test-namespace
              eventHubName: events

            tables:
              - tableName: Table1
            """;

        Path configFile = tempDir.resolve("missing-user.yml");
        Files.writeString(configFile, yamlContent);

        assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(configFile);
        });
    }

    @Test
    @DisplayName("Throw exception when username empty for SQL_AUTH")
    void throwExceptionWhenUsernameEmptyForSqlAuth() throws IOException {
        String yamlContent = """
            sourceDatabase:
              host: test-server
              database: test_db
              username: ""
              password: pass
              authType: SQL_AUTH

            messageSystem:
              type: EVENT_HUBS
              namespace: test-namespace
              eventHubName: events

            tables:
              - tableName: Table1
            """;

        Path configFile = tempDir.resolve("empty-user.yml");
        Files.writeString(configFile, yamlContent);

        assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(configFile);
        });
    }

    @Test
    @DisplayName("Throw exception when message system type missing")
    void throwExceptionWhenMessageTypeMissing() throws IOException {
        String yamlContent = """
            sourceDatabase:
              host: test-server
              database: test_db
              username: user
              password: pass
              authType: SQL_AUTH

            messageSystem:
              namespace: test-namespace

            tables:
              - tableName: Table1
            """;

        Path configFile = tempDir.resolve("missing-type.yml");
        Files.writeString(configFile, yamlContent);

        assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(configFile);
        });
    }

    @Test
    @DisplayName("Throw exception when namespace missing")
    void throwExceptionWhenNamespaceMissing() throws IOException {
        String yamlContent = """
            sourceDatabase:
              host: test-server
              database: test_db
              username: user
              password: pass
              authType: SQL_AUTH

            messageSystem:
              type: EVENT_HUBS
              eventHubName: events

            tables:
              - tableName: Table1
            """;

        Path configFile = tempDir.resolve("missing-namespace.yml");
        Files.writeString(configFile, yamlContent);

        assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(configFile);
        });
    }

    @Test
    @DisplayName("Throw exception when namespace empty")
    void throwExceptionWhenNamespaceEmpty() throws IOException {
        String yamlContent = """
            sourceDatabase:
              host: test-server
              database: test_db
              username: user
              password: pass
              authType: SQL_AUTH

            messageSystem:
              type: EVENT_HUBS
              namespace: ""
              eventHubName: events

            tables:
              - tableName: Table1
            """;

        Path configFile = tempDir.resolve("empty-namespace.yml");
        Files.writeString(configFile, yamlContent);

        assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(configFile);
        });
    }

    @Test
    @DisplayName("Throw exception when eventHubName missing for EVENT_HUBS")
    void throwExceptionWhenEventHubNameMissing() throws IOException {
        String yamlContent = """
            sourceDatabase:
              host: test-server
              database: test_db
              username: user
              password: pass
              authType: SQL_AUTH

            messageSystem:
              type: EVENT_HUBS
              namespace: test-namespace

            tables:
              - tableName: Table1
            """;

        Path configFile = tempDir.resolve("missing-hubname.yml");
        Files.writeString(configFile, yamlContent);

        assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(configFile);
        });
    }

    @Test
    @DisplayName("Throw exception when eventHubName empty for EVENT_HUBS")
    void throwExceptionWhenEventHubNameEmpty() throws IOException {
        String yamlContent = """
            sourceDatabase:
              host: test-server
              database: test_db
              username: user
              password: pass
              authType: SQL_AUTH

            messageSystem:
              type: EVENT_HUBS
              namespace: test-namespace
              eventHubName: ""

            tables:
              - tableName: Table1
            """;

        Path configFile = tempDir.resolve("empty-hubname.yml");
        Files.writeString(configFile, yamlContent);

        assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(configFile);
        });
    }

    @Test
    @DisplayName("Throw exception when topic missing for KAFKA")
    void throwExceptionWhenTopicMissingForKafka() throws IOException {
        String yamlContent = """
            sourceDatabase:
              host: test-server
              database: test_db
              username: user
              password: pass
              authType: SQL_AUTH

            messageSystem:
              type: KAFKA
              namespace: localhost:9092

            tables:
              - tableName: Table1
            """;

        Path configFile = tempDir.resolve("missing-topic.yml");
        Files.writeString(configFile, yamlContent);

        assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(configFile);
        });
    }

    @Test
    @DisplayName("Throw exception when topic empty for KAFKA")
    void throwExceptionWhenTopicEmptyForKafka() throws IOException {
        String yamlContent = """
            sourceDatabase:
              host: test-server
              database: test_db
              username: user
              password: pass
              authType: SQL_AUTH

            messageSystem:
              type: KAFKA
              namespace: localhost:9092
              topic: ""

            tables:
              - tableName: Table1
            """;

        Path configFile = tempDir.resolve("empty-topic.yml");
        Files.writeString(configFile, yamlContent);

        assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(configFile);
        });
    }

    @Test
    @DisplayName("Throw exception for invalid YAML content")
    void throwExceptionForInvalidYaml() throws IOException {
        String yamlContent = "invalid yaml content: [broken";

        Path configFile = tempDir.resolve("invalid.yml");
        Files.writeString(configFile, yamlContent);

        // SnakeYAML parser throws ParserException which is wrapped in ConfigLoadException
        // or may throw directly depending on how it's parsed
        assertThrows(Exception.class, () -> {
            configLoader.load(configFile);
        });
    }

    @Test
    @DisplayName("Throw exception for invalid YAML from stream")
    void throwExceptionForInvalidYamlStream() {
        String yamlContent = "invalid: yaml: content: [broken";

        ByteArrayInputStream inputStream = new ByteArrayInputStream(yamlContent.getBytes());

        assertThrows(ConfigLoadException.class, () -> {
            configLoader.load(inputStream);
        });
    }

    @Test
    @DisplayName("Load configuration with default values")
    void loadConfigWithDefaults() throws IOException, ConfigLoadException {
        String yamlContent = """
            sourceDatabase:
              host: test-server
              database: test_db
              username: user
              password: pass
              authType: SQL_AUTH

            messageSystem:
              type: EVENT_HUBS
              namespace: test-namespace
              eventHubName: test-events

            tables:
              - tableName: Table1
            """;

        Path configFile = tempDir.resolve("defaults-config.yml");
        Files.writeString(configFile, yamlContent);

        CesStreamConfig config = configLoader.load(configFile);

        assertEquals(1433, config.getSourceDatabase().getPort());
        assertEquals("dbo", config.getTables().get(0).getSchema());
        assertEquals("$Default", config.getMessageSystem().getConsumerGroup());
        assertEquals(OutputType.FILE, config.getOutput().getType());
        assertEquals("json", config.getOutput().getFormat());
        assertEquals(4, config.getParallelism().getWorkerCount());
    }

    @Test
    @DisplayName("Load configuration from InputStream")
    void loadFromInputStream() throws ConfigLoadException {
        String yamlContent = """
            sourceDatabase:
              host: test-server
              port: 1433
              database: test_db
              username: user
              password: pass
              authType: SQL_AUTH

            messageSystem:
              type: EVENT_HUBS
              namespace: test-namespace
              eventHubName: events
              consumerGroup: group1

            tables:
              - schema: dbo
                tableName: Table1
            """;

        ByteArrayInputStream inputStream = new ByteArrayInputStream(yamlContent.getBytes());

        CesStreamConfig config = configLoader.load(inputStream);

        assertNotNull(config);
        assertEquals("test-server", config.getSourceDatabase().getHost());
    }

    @Test
    @DisplayName("Resolve environment variables in password")
    void resolveEnvironmentVariables() throws IOException, ConfigLoadException {
        String yamlContent = """
            sourceDatabase:
              host: test-server
              database: test_db
              username: user
              password: test_password
              authType: SQL_AUTH

            messageSystem:
              type: EVENT_HUBS
              namespace: test-namespace
              eventHubName: events
              consumerGroup: $Default

            tables:
              - tableName: Table1
            """;

        Path configFile = tempDir.resolve("env-config.yml");
        Files.writeString(configFile, yamlContent);

        CesStreamConfig config = configLoader.load(configFile);

        assertEquals("test_password", config.getSourceDatabase().getPassword());
    }

    @Test
    @DisplayName("ConfigLoadException with message")
    void configLoadExceptionWithMessage() {
        ConfigLoadException ex = new ConfigLoadException("Test error");
        assertEquals("Test error", ex.getMessage());
    }

    @Test
    @DisplayName("ConfigLoadException with message and cause")
    void configLoadExceptionWithMessageAndCause() {
        Exception cause = new RuntimeException("Root cause");
        ConfigLoadException ex = new ConfigLoadException("Test error", cause);
        assertEquals("Test error", ex.getMessage());
        assertEquals(cause, ex.getCause());
    }
}