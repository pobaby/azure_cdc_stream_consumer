package com.example.cdc.connector;

import com.example.cdc.config.AuthenticationType;
import com.example.cdc.config.AuthenticationConfig;
import com.example.cdc.config.MessageSystemConfig;
import com.example.cdc.faulttolerance.Checkpoint;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * Unit tests for KafkaConnector using mocks and reflection.
 * Note: KafkaConsumer is created inside initialize(), so we use reflection
 * to inject a mock consumer for testing.
 */
@ExtendWith(MockitoExtension.class)
class KafkaConnectorTest {

    @Mock
    private KafkaConsumer<String, String> mockKafkaConsumer;

    @Mock
    private PartitionInfo mockPartitionInfo;

    private KafkaConnector connector;
    private MessageSystemConfig config;

    @BeforeEach
    void setUp() {
        connector = new KafkaConnector();

        // Create test config
        config = new MessageSystemConfig();
        config.setNamespace("localhost:9092");
        config.setTopic("test-topic");
        config.setConsumerGroup("test-group");
    }

    @Test
    @DisplayName("Get source type returns KAFKA")
    void getSourceTypeReturnsKafka() {
        assertEquals("KAFKA", connector.getSourceType());
    }

    @Test
    @DisplayName("Get source name returns topic when config is set")
    void getSourceNameReturnsTopic() throws Exception {
        // Use reflection to set config field
        setConfigField(connector, config);

        assertEquals("test-topic", connector.getSourceName());
    }

    @Test
    @DisplayName("Get source name returns unknown when config is null")
    void getSourceNameReturnsUnknownWhenNull() {
        assertEquals("unknown", connector.getSourceName());
    }

    @Test
    @DisplayName("Get current checkpoint returns null initially")
    void getCurrentCheckpointReturnsNullInitially() {
        assertNull(connector.getCurrentCheckpoint());
    }

    @Test
    @DisplayName("Get current checkpoint returns value after seek")
    void getCurrentCheckpointReturnsValueAfterSeek() throws Exception {
        // Set consumer field to enable seeking
        setConsumerField(connector, mockKafkaConsumer);

        Checkpoint checkpoint = new Checkpoint("KAFKA", "test-topic", "0", 100L, Instant.now(), Instant.now());

        connector.seekToCheckpoint(checkpoint);

        Checkpoint result = connector.getCurrentCheckpoint();
        assertNotNull(result);
        assertEquals(100L, result.getSequenceNumber());
    }

    @Test
    @DisplayName("Get partitions returns empty list when consumer is null")
    void getPartitionsReturnsEmptyWhenNull() {
        List<String> partitions = connector.getPartitions();
        assertNotNull(partitions);
        assertTrue(partitions.isEmpty());
    }

    @Test
    @DisplayName("Get partitions returns partition list when consumer is set")
    void getPartitionsReturnsListWhenSet() throws Exception {
        // Use reflection to set config and consumer
        setConfigField(connector, config);
        setConsumerField(connector, mockKafkaConsumer);

        // Mock partition info
        when(mockPartitionInfo.partition()).thenReturn(0, 1, 2);
        when(mockKafkaConsumer.partitionsFor("test-topic"))
            .thenReturn(Arrays.asList(mockPartitionInfo, mockPartitionInfo, mockPartitionInfo));

        List<String> partitions = connector.getPartitions();

        assertNotNull(partitions);
        assertEquals(3, partitions.size());
        assertTrue(partitions.contains("0"));
        assertTrue(partitions.contains("1"));
        assertTrue(partitions.contains("2"));
    }

    @Test
    @DisplayName("Seek to checkpoint does nothing for null checkpoint")
    void seekToCheckpointDoesNothingForNull() throws ConnectorException {
        connector.seekToCheckpoint(null);
        // No exception should be thrown
    }

    @Test
    @DisplayName("Seek to checkpoint does nothing for invalid checkpoint")
    void seekToCheckpointDoesNothingForInvalid() throws ConnectorException {
        Checkpoint invalidCheckpoint = new Checkpoint("KAFKA", "test-topic", "0", -1L, Instant.now(), Instant.now());
        connector.seekToCheckpoint(invalidCheckpoint);
        // No exception should be thrown
    }

    @Test
    @DisplayName("Seek to checkpoint seeks to valid position")
    void seekToCheckpointSeeksToPosition() throws Exception {
        // Set consumer field
        setConsumerField(connector, mockKafkaConsumer);

        Checkpoint checkpoint = new Checkpoint("KAFKA", "test-topic", "0", 100L, Instant.now(), Instant.now());

        connector.seekToCheckpoint(checkpoint);

        verify(mockKafkaConsumer).seek(any(TopicPartition.class), eq(100L));
    }

    @Test
    @DisplayName("Commit checkpoint does nothing when consumer is null")
    void commitCheckpointDoesNothingWhenNull() {
        Checkpoint checkpoint = new Checkpoint("KAFKA", "test-topic", "0", 100L, Instant.now(), Instant.now());
        connector.commitCheckpoint(checkpoint);
        // No exception
    }

    @Test
    @DisplayName("Commit checkpoint does nothing when checkpoint is null")
    void commitCheckpointDoesNothingForNullCheckpoint() throws Exception {
        setConsumerField(connector, mockKafkaConsumer);
        connector.commitCheckpoint(null);
        // No exception
    }

    @Test
    @DisplayName("Close handles null consumer gracefully")
    void closeHandlesNullConsumer() {
        connector.close();
        // No exception
    }

    @Test
    @DisplayName("Close closes consumer when set")
    void closeClosesConsumer() throws Exception {
        setConsumerField(connector, mockKafkaConsumer);
        doNothing().when(mockKafkaConsumer).close();

        connector.close();

        verify(mockKafkaConsumer).close();
    }

    @Test
    @DisplayName("Initialize throws ConnectorException on failure")
    void initializeThrowsOnFailure() {
        // Create config with invalid settings that will cause initialization to fail
        // Since we can't mock KafkaConsumer constructor, this test verifies error handling
        config.setNamespace("invalid-host:99999");

        assertThrows(ConnectorException.class, () -> {
            connector.initialize(config);
        });
    }

    @Test
    @DisplayName("Start consuming throws when not initialized")
    void startConsumingThrowsWhenNotInitialized() {
        MessageListener listener = mock(MessageListener.class);

        assertThrows(ConnectorException.class, () -> {
            connector.startConsuming(listener);
        });
    }

    @Test
    @DisplayName("Stop consuming handles null consumer thread")
    void stopConsumingHandlesNullThread() {
        connector.stopConsuming();
        // No exception
    }

    @Test
    @DisplayName("Connector handles SASL PLAIN authentication config")
    void connectorHandlesSaslPlainAuth() throws Exception {
        AuthenticationConfig authConfig = new AuthenticationConfig();
        authConfig.setType(AuthenticationType.SASL_PLAIN);
        authConfig.setUsername("user");
        authConfig.setPassword("password");
        config.setAuth(authConfig);

        // This would normally create a real consumer, so we just verify
        // the config is properly stored
        setConfigField(connector, config);

        assertEquals("test-topic", connector.getSourceName());
    }

    /**
     * Helper method to set the config field via reflection.
     */
    private void setConfigField(KafkaConnector connector, MessageSystemConfig config) throws Exception {
        Field field = KafkaConnector.class.getDeclaredField("config");
        field.setAccessible(true);
        field.set(connector, config);
    }

    /**
     * Helper method to set the consumer field via reflection.
     */
    private void setConsumerField(KafkaConnector connector, KafkaConsumer<String, String> consumer) throws Exception {
        Field field = KafkaConnector.class.getDeclaredField("consumer");
        field.setAccessible(true);
        field.set(connector, consumer);
    }
}