package com.example.cdc.service;

import com.example.cdc.config.AuthenticationConfig;
import com.example.cdc.config.AuthenticationType;
import com.example.cdc.config.CesStreamConfig;
import com.example.cdc.config.MessageSystemConfig;
import com.example.cdc.config.MessageSystemType;
import com.example.cdc.config.OutputConfig;
import com.example.cdc.config.OutputType;
import com.example.cdc.config.TableCaptureConfig;
import com.example.cdc.connector.ConnectorException;
import com.example.cdc.connector.MockEventHubsConnector;
import com.example.cdc.connector.MockKafkaConnector;
import com.example.cdc.parser.ChangeEvent;
import com.example.cdc.parser.CloudEventParser;
import com.example.cdc.parser.OperationType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for CdcConsumerService.
 */
class CdcConsumerServiceTest {

    @TempDir
    Path tempDir;

    private CesStreamConfig createTestConfig(MessageSystemType type) {
        CesStreamConfig config = new CesStreamConfig();

        // Message system config
        MessageSystemConfig msgConfig = new MessageSystemConfig();
        msgConfig.setType(type);
        msgConfig.setNamespace("test-namespace");
        if (type == MessageSystemType.EVENT_HUBS) {
            msgConfig.setEventHubName("test-hub");
        } else {
            msgConfig.setTopic("test-topic");
        }
        msgConfig.setConsumerGroup("test-group");
        AuthenticationConfig auth = new AuthenticationConfig();
        auth.setType(AuthenticationType.CONNECTION_STRING);
        msgConfig.setAuth(auth);
        config.setMessageSystem(msgConfig);

        // Output config
        OutputConfig outputConfig = new OutputConfig();
        outputConfig.setType(OutputType.FILE);
        outputConfig.setOutputPath(tempDir.toString());
        outputConfig.setFormat("json");
        config.setOutput(outputConfig);

        // Tables
        TableCaptureConfig table = new TableCaptureConfig();
        table.setSchema("dbo");
        table.setTableName("TestTable");
        config.setTables(List.of(table));

        return config;
    }

    @Test
    @DisplayName("Create service with Event Hubs config")
    void createServiceWithEventHubsConfig() throws ConnectorException {
        CesStreamConfig config = createTestConfig(MessageSystemType.EVENT_HUBS);

        CdcConsumerService service = new CdcConsumerService(config);

        assertNotNull(service);
        assertFalse(service.isRunning());
        assertEquals(0, service.getProcessedCount());
    }

    @Test
    @DisplayName("Create service with Kafka config")
    void createServiceWithKafkaConfig() throws ConnectorException {
        CesStreamConfig config = createTestConfig(MessageSystemType.KAFKA);

        CdcConsumerService service = new CdcConsumerService(config);

        assertNotNull(service);
        assertFalse(service.isRunning());
    }

    @Test
    @DisplayName("Create service with LOG output type")
    void createServiceWithLogOutputType() throws ConnectorException {
        CesStreamConfig config = createTestConfig(MessageSystemType.KAFKA);
        config.getOutput().setType(OutputType.LOG);

        CdcConsumerService service = new CdcConsumerService(config);

        assertNotNull(service);
    }

    @Test
    @DisplayName("Throw exception for unsupported output type")
    void throwExceptionForUnsupportedOutputType() {
        CesStreamConfig config = createTestConfig(MessageSystemType.KAFKA);
        config.getOutput().setType(OutputType.QUEUE);

        assertThrows(RuntimeException.class, () -> {
            new CdcConsumerService(config);
        });
    }

    @Test
    @DisplayName("Start and stop service")
    void startAndStopService() throws ConnectorException {
        CesStreamConfig config = createTestConfig(MessageSystemType.EVENT_HUBS);
        CdcConsumerService service = new CdcConsumerService(config);

        service.start();
        assertTrue(service.isRunning());

        service.stop();
        assertFalse(service.isRunning());
    }

    @Test
    @DisplayName("Get processed count")
    void getProcessedCount() throws ConnectorException {
        CesStreamConfig config = createTestConfig(MessageSystemType.KAFKA);
        CdcConsumerService service = new CdcConsumerService(config);

        assertEquals(0, service.getProcessedCount());
    }

    @Test
    @DisplayName("Service handles null message in onMessage")
    void handlesNullMessageInOnMessage() throws ConnectorException {
        CesStreamConfig config = createTestConfig(MessageSystemType.KAFKA);
        CdcConsumerService service = new CdcConsumerService(config);

        // Service should ignore messages when not running
        com.example.cdc.connector.Message message = new com.example.cdc.connector.Message(
            "test", "0", 1, Instant.now(), "key"
        );
        service.onMessage(message);
        assertEquals(0, service.getProcessedCount());
    }
}