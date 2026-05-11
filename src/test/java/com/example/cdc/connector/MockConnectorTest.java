package com.example.cdc.connector;

import com.example.cdc.config.AuthenticationConfig;
import com.example.cdc.config.AuthenticationType;
import com.example.cdc.config.MessageSystemConfig;
import com.example.cdc.config.MessageSystemType;
import com.example.cdc.faulttolerance.Checkpoint;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for Mock connectors.
 */
class MockConnectorTest {

    private MockEventHubsConnector eventHubsConnector;
    private MockKafkaConnector kafkaConnector;
    private MessageSystemConfig eventHubsConfig;
    private MessageSystemConfig kafkaConfig;

    @BeforeEach
    void setUp() throws ConnectorException {
        eventHubsConfig = createEventHubsConfig();
        kafkaConfig = createKafkaConfig();

        eventHubsConnector = new MockEventHubsConnector();
        kafkaConnector = new MockKafkaConnector();

        eventHubsConnector.initialize(eventHubsConfig);
        kafkaConnector.initialize(kafkaConfig);
    }

    @Test
    @DisplayName("Initialize Event Hubs connector")
    void initializeEventHubsConnector() {
        assertEquals("EVENT_HUBS", eventHubsConnector.getSourceType());
        assertEquals("test-hub", eventHubsConnector.getSourceName());
        assertFalse(eventHubsConnector.isRunning());
    }

    @Test
    @DisplayName("Initialize Kafka connector")
    void initializeKafkaConnector() {
        assertEquals("KAFKA", kafkaConnector.getSourceType());
        assertEquals("test-topic", kafkaConnector.getSourceName());
        assertFalse(kafkaConnector.isRunning());
    }

    @Test
    @DisplayName("Start and stop Event Hubs consuming")
    void startAndStopEventHubsConsuming() throws ConnectorException {
        eventHubsConnector.startConsuming(new TestMessageListener());
        assertTrue(eventHubsConnector.isRunning());

        eventHubsConnector.stopConsuming();
        assertFalse(eventHubsConnector.isRunning());
    }

    @Test
    @DisplayName("Start and stop Kafka consuming")
    void startAndStopKafkaConsuming() throws ConnectorException {
        kafkaConnector.startConsuming(new TestMessageListener());
        assertTrue(kafkaConnector.isRunning());

        kafkaConnector.stopConsuming();
        assertFalse(kafkaConnector.isRunning());
    }

    @Test
    @DisplayName("Get partitions from Event Hubs")
    void getPartitionsFromEventHubs() {
        List<String> partitions = eventHubsConnector.getPartitions();
        assertNotNull(partitions);
        assertFalse(partitions.isEmpty());
        assertEquals("partition-0", partitions.get(0));
    }

    @Test
    @DisplayName("Get partitions from Kafka")
    void getPartitionsFromKafka() {
        List<String> partitions = kafkaConnector.getPartitions();
        assertNotNull(partitions);
        assertFalse(partitions.isEmpty());
        assertEquals("0", partitions.get(0));
    }

    @Test
    @DisplayName("Seek to checkpoint in Event Hubs")
    void seekToCheckpointInEventHubs() throws ConnectorException {
        Checkpoint checkpoint = createTestCheckpoint("EVENT_HUBS", "test-hub", "partition-0", 50);
        eventHubsConnector.seekToCheckpoint(checkpoint);

        eventHubsConnector.commitCheckpoint(checkpoint);
        Checkpoint current = eventHubsConnector.getCurrentCheckpoint();
        assertNotNull(current);
    }

    @Test
    @DisplayName("Seek to checkpoint in Kafka")
    void seekToCheckpointInKafka() throws ConnectorException {
        Checkpoint checkpoint = createTestCheckpoint("KAFKA", "test-topic", "0", 100);
        kafkaConnector.seekToCheckpoint(checkpoint);

        kafkaConnector.commitCheckpoint(checkpoint);
        assertNotNull(kafkaConnector.getCurrentCheckpoint());
    }

    @Test
    @DisplayName("Seek to null checkpoint does nothing")
    void seekToNullCheckpoint() throws ConnectorException {
        // Should not throw exception
        eventHubsConnector.seekToCheckpoint(null);
        kafkaConnector.seekToCheckpoint(null);
    }

    @Test
    @DisplayName("GetCurrentCheckpoint returns null before any message")
    void getCurrentCheckpointNullBeforeMessages() {
        assertNull(eventHubsConnector.getCurrentCheckpoint());
        assertNull(kafkaConnector.getCurrentCheckpoint());
    }

    @Test
    @DisplayName("Add mock message to Event Hubs")
    void addMockMessageToEventHubs() throws ConnectorException {
        eventHubsConnector.addMockMessage("test message 1");
        eventHubsConnector.addMockMessage("test message 2");

        List<String> messages = new ArrayList<>();
        eventHubsConnector.startConsuming(new MessageListener() {
            @Override
            public void onMessage(Message message) {
                messages.add(message.getRawContent());
            }

            @Override
            public void onError(Exception error) {
                // Do nothing
            }
        });

        try {
            Thread.sleep(300);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        eventHubsConnector.stopConsuming();
        assertFalse(messages.isEmpty());
    }

    @Test
    @DisplayName("Add mock message to Kafka")
    void addMockMessageToKafka() throws ConnectorException {
        kafkaConnector.addMockMessage("kafka message 1");
        kafkaConnector.addMockMessage("kafka message 2");

        List<String> messages = new ArrayList<>();
        kafkaConnector.startConsuming(new MessageListener() {
            @Override
            public void onMessage(Message message) {
                messages.add(message.getRawContent());
            }

            @Override
            public void onError(Exception error) {
                // Do nothing
            }
        });

        try {
            Thread.sleep(300);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        kafkaConnector.stopConsuming();
        assertFalse(messages.isEmpty());
    }

    @Test
    @DisplayName("Get listener after start consuming")
    void getListenerAfterStartConsuming() throws ConnectorException {
        TestMessageListener listener = new TestMessageListener();
        eventHubsConnector.startConsuming(listener);
        assertNotNull(eventHubsConnector.getListener());
        assertEquals(listener, eventHubsConnector.getListener());

        kafkaConnector.startConsuming(listener);
        assertNotNull(kafkaConnector.getListener());
        assertEquals(listener, kafkaConnector.getListener());
    }

    @Test
    @DisplayName("Get listener before start consuming returns null")
    void getListenerBeforeStartConsuming() {
        assertNull(eventHubsConnector.getListener());
        assertNull(kafkaConnector.getListener());
    }

    @Test
    @DisplayName("Close connectors")
    void closeConnectors() {
        eventHubsConnector.close();
        kafkaConnector.close();

        assertFalse(eventHubsConnector.isRunning());
        assertFalse(kafkaConnector.isRunning());
    }

    @Test
    @DisplayName("Close connectors after consuming")
    void closeConnectorsAfterConsuming() throws ConnectorException {
        eventHubsConnector.startConsuming(new TestMessageListener());
        kafkaConnector.startConsuming(new TestMessageListener());

        eventHubsConnector.close();
        kafkaConnector.close();

        assertFalse(eventHubsConnector.isRunning());
        assertFalse(kafkaConnector.isRunning());
    }

    @Test
    @DisplayName("Multiple close calls are safe")
    void multipleCloseCallsSafe() {
        eventHubsConnector.close();
        eventHubsConnector.close();
        eventHubsConnector.close();

        kafkaConnector.close();
        kafkaConnector.close();
        kafkaConnector.close();

        assertFalse(eventHubsConnector.isRunning());
        assertFalse(kafkaConnector.isRunning());
    }

    @Test
    @DisplayName("Get source name when config is null")
    void getSourceNameWhenConfigNull() {
        MockEventHubsConnector uninitializedConnector = new MockEventHubsConnector();
        assertEquals("unknown", uninitializedConnector.getSourceName());

        MockKafkaConnector uninitializedKafka = new MockKafkaConnector();
        assertEquals("unknown", uninitializedKafka.getSourceName());
    }

    @Test
    @DisplayName("Commit checkpoint updates current checkpoint")
    void commitCheckpointUpdatesCurrent() {
        Checkpoint checkpoint = createTestCheckpoint("EVENT_HUBS", "test-hub", "partition-0", 50);
        eventHubsConnector.commitCheckpoint(checkpoint);

        Checkpoint current = eventHubsConnector.getCurrentCheckpoint();
        assertNotNull(current);
        assertEquals(50L, current.getSequenceNumber());
    }

    @Test
    @DisplayName("Commit checkpoint in Kafka updates current")
    void commitCheckpointKafkaUpdatesCurrent() {
        Checkpoint checkpoint = createTestCheckpoint("KAFKA", "test-topic", "0", 100);
        kafkaConnector.commitCheckpoint(checkpoint);

        Checkpoint current = kafkaConnector.getCurrentCheckpoint();
        assertNotNull(current);
        assertEquals(100L, current.getSequenceNumber());
    }

    @Test
    @DisplayName("Multiple stop calls are safe")
    void multipleStopCallsSafe() throws ConnectorException {
        eventHubsConnector.startConsuming(new TestMessageListener());
        eventHubsConnector.stopConsuming();
        eventHubsConnector.stopConsuming();
        eventHubsConnector.stopConsuming();

        kafkaConnector.startConsuming(new TestMessageListener());
        kafkaConnector.stopConsuming();
        kafkaConnector.stopConsuming();
        kafkaConnector.stopConsuming();

        assertFalse(eventHubsConnector.isRunning());
        assertFalse(kafkaConnector.isRunning());
    }

    // Helper methods and classes

    private MessageSystemConfig createEventHubsConfig() {
        MessageSystemConfig config = new MessageSystemConfig();
        config.setType(MessageSystemType.EVENT_HUBS);
        config.setNamespace("test-namespace.servicebus.windows.net");
        config.setEventHubName("test-hub");
        config.setConsumerGroup("$Default");

        AuthenticationConfig auth = new AuthenticationConfig();
        auth.setType(AuthenticationType.CONNECTION_STRING);
        config.setAuth(auth);

        return config;
    }

    private MessageSystemConfig createKafkaConfig() {
        MessageSystemConfig config = new MessageSystemConfig();
        config.setType(MessageSystemType.KAFKA);
        config.setNamespace("localhost:9092");
        config.setTopic("test-topic");
        config.setConsumerGroup("test-group");

        AuthenticationConfig auth = new AuthenticationConfig();
        auth.setType(AuthenticationType.SASL_PLAIN);
        config.setAuth(auth);

        return config;
    }

    private Checkpoint createTestCheckpoint(String sourceType, String sourceName,
                                            String partitionId, long sequenceNumber) {
        return new Checkpoint(
            sourceType,
            sourceName,
            partitionId,
            sequenceNumber,
            Instant.now(),
            Instant.now()
        );
    }

    private static class TestMessageListener implements MessageListener {
        @Override
        public void onMessage(Message message) {
            // Do nothing
        }

        @Override
        public void onError(Exception error) {
            // Do nothing
        }
    }
}