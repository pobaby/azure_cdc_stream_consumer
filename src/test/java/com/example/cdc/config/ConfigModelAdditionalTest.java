package com.example.cdc.config;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for configuration model classes - additional coverage.
 */
class ConfigModelAdditionalTest {

    @Test
    @DisplayName("AuthenticationConfig all fields")
    void authenticationConfigFields() {
        AuthenticationConfig config = new AuthenticationConfig();
        config.setType(AuthenticationType.CONNECTION_STRING);
        config.setConnectionString("test-connection-string");
        config.setUsername("test-user");
        config.setPassword("test-password");

        assertEquals(AuthenticationType.CONNECTION_STRING, config.getType());
        assertEquals("test-connection-string", config.getConnectionString());
        assertEquals("test-user", config.getUsername());
        assertEquals("test-password", config.getPassword());
    }

    @Test
    @DisplayName("CesStreamConfig all fields")
    void cesStreamConfigAllFields() {
        CesStreamConfig config = new CesStreamConfig();
        config.setSourceDatabase(new SourceDatabaseConfig());
        config.setMessageSystem(new MessageSystemConfig());
        config.setTables(java.util.List.of(new TableCaptureConfig()));
        config.setOutput(new OutputConfig());
        config.setParallelism(new ParallelismConfig());

        assertNotNull(config.getSourceDatabase());
        assertNotNull(config.getMessageSystem());
        assertNotNull(config.getTables());
        assertNotNull(config.getOutput());
        assertNotNull(config.getParallelism());
    }

    @Test
    @DisplayName("SourceDatabaseConfig all fields")
    void sourceDatabaseConfigAllFields() {
        SourceDatabaseConfig config = new SourceDatabaseConfig();
        config.setHost("test-host");
        config.setPort(1433);
        config.setDatabase("test-db");
        config.setUsername("user");
        config.setPassword("pass");
        config.setAuthType(AuthenticationType.SQL_AUTH);

        assertEquals("test-host", config.getHost());
        assertEquals(1433, config.getPort());
        assertEquals("test-db", config.getDatabase());
        assertEquals("user", config.getUsername());
        assertEquals("pass", config.getPassword());
        assertEquals(AuthenticationType.SQL_AUTH, config.getAuthType());
    }

    @Test
    @DisplayName("TableCaptureConfig all fields")
    void tableCaptureConfigAllFields() {
        TableCaptureConfig config = new TableCaptureConfig();
        config.setSchema("sales");
        config.setTableName("Orders");

        assertEquals("sales", config.getSchema());
        assertEquals("Orders", config.getTableName());
    }

    @Test
    @DisplayName("ParallelismConfig all fields")
    void parallelismConfigAllFields() {
        ParallelismConfig config = new ParallelismConfig();
        config.setWorkerCount(8);
        config.setLocalQueueSize(2000);
        config.setSharedQueueSize(10000);
        config.setBatchSize(200);
        config.setBatchInterval(java.time.Duration.ofSeconds(2));

        assertEquals(8, config.getWorkerCount());
        assertEquals(2000, config.getLocalQueueSize());
        assertEquals(10000, config.getSharedQueueSize());
        assertEquals(200, config.getBatchSize());
        assertEquals(java.time.Duration.ofSeconds(2), config.getBatchInterval());
    }

    @Test
    @DisplayName("OutputConfig all fields")
    void outputConfigAllFields() {
        OutputConfig config = new OutputConfig();
        config.setType(OutputType.LOG);
        config.setOutputPath("/tmp/output");
        config.setFormat("avro");
        config.setQueuePath("/tmp/queue");

        assertEquals(OutputType.LOG, config.getType());
        assertEquals("/tmp/output", config.getOutputPath());
        assertEquals("avro", config.getFormat());
        assertEquals("/tmp/queue", config.getQueuePath());
    }

    @Test
    @DisplayName("MessageSystemConfig all fields")
    void messageSystemConfigAllFields() {
        MessageSystemConfig config = new MessageSystemConfig();
        config.setType(MessageSystemType.KAFKA);
        config.setNamespace("kafka:9092");
        config.setTopic("test-topic");
        config.setEventHubName("test-hub");
        config.setConsumerGroup("test-group");
        config.setAuth(new AuthenticationConfig());

        assertEquals(MessageSystemType.KAFKA, config.getType());
        assertEquals("kafka:9092", config.getNamespace());
        assertEquals("test-topic", config.getTopic());
        assertEquals("test-hub", config.getEventHubName());
        assertEquals("test-group", config.getConsumerGroup());
        assertNotNull(config.getAuth());
    }

    @Test
    @DisplayName("OutputType fromValue")
    void outputTypeFromValue() {
        assertEquals(OutputType.FILE, OutputType.fromValue("FILE"));
        assertEquals(OutputType.LOG, OutputType.fromValue("LOG"));
        assertEquals(OutputType.QUEUE, OutputType.fromValue("QUEUE"));
        assertThrows(IllegalArgumentException.class, () -> OutputType.fromValue("UNKNOWN"));
    }

    @Test
    @DisplayName("AuthenticationType fromValue")
    void authenticationTypeFromValue() {
        assertEquals(AuthenticationType.SQL_AUTH, AuthenticationType.fromValue("sql_auth"));
        assertEquals(AuthenticationType.CONNECTION_STRING, AuthenticationType.fromValue("connection_string"));
        assertEquals(AuthenticationType.MANAGED_IDENTITY, AuthenticationType.fromValue("managed_identity"));
        assertEquals(AuthenticationType.SASL_PLAIN, AuthenticationType.fromValue("sasl_plain"));
        assertThrows(IllegalArgumentException.class, () -> AuthenticationType.fromValue("unknown"));
    }

    @Test
    @DisplayName("MessageSystemType fromValue")
    void messageSystemTypeFromValue() {
        assertEquals(MessageSystemType.EVENT_HUBS, MessageSystemType.fromValue("event_hubs"));
        assertEquals(MessageSystemType.KAFKA, MessageSystemType.fromValue("kafka"));
        assertThrows(IllegalArgumentException.class, () -> MessageSystemType.fromValue("unknown"));
    }
}