package com.example.cdc.connector;

import com.azure.messaging.eventhubs.EventHubConsumerClient;
import com.example.cdc.config.AuthenticationType;
import com.example.cdc.config.AuthenticationConfig;
import com.example.cdc.config.MessageSystemConfig;
import com.example.cdc.faulttolerance.Checkpoint;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.lang.reflect.Field;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * Unit tests for EventHubsConnector using mocks and reflection.
 * Note: EventHubConsumerClient is created inside initialize(), so we use reflection
 * to inject a mock client for testing.
 */
@ExtendWith(MockitoExtension.class)
class EventHubsConnectorTest {

    @Mock
    private EventHubConsumerClient mockConsumerClient;

    private EventHubsConnector connector;
    private MessageSystemConfig config;

    @BeforeEach
    void setUp() {
        connector = new EventHubsConnector();

        // Create test config
        config = new MessageSystemConfig();
        config.setNamespace("my-eventhub.servicebus.windows.net");
        config.setEventHubName("test-eventhub");
        config.setConsumerGroup("$Default");

        // Auth config required for Event Hubs
        AuthenticationConfig authConfig = new AuthenticationConfig();
        authConfig.setType(AuthenticationType.CONNECTION_STRING);
        authConfig.setConnectionString("Endpoint=sb://my-eventhub.servicebus.windows.net/;SharedAccessKeyName=key;SharedAccessKey=value");
        config.setAuth(authConfig);
    }

    @Test
    @DisplayName("Get source type returns EVENT_HUBS")
    void getSourceTypeReturnsEventHubs() {
        assertEquals("EVENT_HUBS", connector.getSourceType());
    }

    @Test
    @DisplayName("Get source name returns eventHubName when config is set")
    void getSourceNameReturnsEventHubName() throws Exception {
        setConfigField(connector, config);
        assertEquals("test-eventhub", connector.getSourceName());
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
        Checkpoint checkpoint = new Checkpoint("EVENT_HUBS", "test-eventhub", "0", 100L, Instant.now(), Instant.now());

        // Use seekToCheckpoint which sets the internal checkpoint
        connector.seekToCheckpoint(checkpoint);

        Checkpoint result = connector.getCurrentCheckpoint();
        assertNotNull(result);
        assertEquals(100L, result.getSequenceNumber());
    }

    @Test
    @DisplayName("Get partitions returns empty list when partitionIds is null")
    void getPartitionsReturnsEmptyWhenNull() {
        List<String> partitions = connector.getPartitions();
        assertNotNull(partitions);
        assertTrue(partitions.isEmpty());
    }

    @Test
    @DisplayName("Get partitions returns list when partitionIds is set")
    void getPartitionsReturnsListWhenSet() throws Exception {
        setPartitionIdsField(connector, Arrays.asList("0", "1", "2"));

        List<String> partitions = connector.getPartitions();

        assertNotNull(partitions);
        assertEquals(3, partitions.size());
        assertTrue(partitions.contains("0"));
        assertTrue(partitions.contains("1"));
        assertTrue(partitions.contains("2"));
    }

    @Test
    @DisplayName("Seek to checkpoint throws for null checkpoint")
    void seekToCheckpointThrowsForNull() {
        assertThrows(ConnectorException.class, () -> {
            connector.seekToCheckpoint(null);
        });
    }

    @Test
    @DisplayName("Seek to checkpoint throws for invalid checkpoint")
    void seekToCheckpointThrowsForInvalid() {
        Checkpoint invalidCheckpoint = new Checkpoint("EVENT_HUBS", "test-eventhub", "0", -1L, Instant.now(), Instant.now());
        assertThrows(ConnectorException.class, () -> {
            connector.seekToCheckpoint(invalidCheckpoint);
        });
    }

    @Test
    @DisplayName("Seek to checkpoint sets currentCheckpoint for valid checkpoint")
    void seekToCheckpointSetsCheckpoint() throws Exception {
        Checkpoint checkpoint = new Checkpoint("EVENT_HUBS", "test-eventhub", "0", 100L, Instant.now(), Instant.now());

        connector.seekToCheckpoint(checkpoint);

        Checkpoint result = connector.getCurrentCheckpoint();
        assertNotNull(result);
        assertEquals(checkpoint, result);
    }

    @Test
    @DisplayName("Commit checkpoint sets currentCheckpoint")
    void commitCheckpointSetsCheckpoint() throws Exception {
        Checkpoint checkpoint = new Checkpoint("EVENT_HUBS", "test-eventhub", "0", 100L, Instant.now(), Instant.now());

        connector.commitCheckpoint(checkpoint);

        Checkpoint result = connector.getCurrentCheckpoint();
        assertNotNull(result);
        assertEquals(checkpoint, result);
    }

    @Test
    @DisplayName("Commit checkpoint handles null checkpoint")
    void commitCheckpointHandlesNull() {
        connector.commitCheckpoint(null);
        // No exception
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
    @DisplayName("Stop consuming stops running flag")
    void stopConsumingStopsRunning() {
        connector.stopConsuming();
        // No exception, sets running = false
    }

    @Test
    @DisplayName("Close handles null consumer client gracefully")
    void closeHandlesNullClient() {
        connector.close();
        // No exception
    }

    @Test
    @DisplayName("Close closes consumer client when set")
    void closeClosesClient() throws Exception {
        setConsumerClientField(connector, mockConsumerClient);
        doNothing().when(mockConsumerClient).close();

        connector.close();

        verify(mockConsumerClient).close();
    }

    @Test
    @DisplayName("Connector handles managed identity authentication config")
    void connectorHandlesManagedIdentity() throws Exception {
        AuthenticationConfig authConfig = new AuthenticationConfig();
        authConfig.setType(AuthenticationType.MANAGED_IDENTITY);
        config.setAuth(authConfig);

        setConfigField(connector, config);
        assertEquals("test-eventhub", connector.getSourceName());
    }

    @Test
    @DisplayName("Connector handles connection string authentication config")
    void connectorHandlesConnectionString() throws Exception {
        setConfigField(connector, config);
        assertEquals("test-eventhub", connector.getSourceName());
    }

    @Test
    @DisplayName("Connector handles null consumer group (uses default)")
    void connectorHandlesNullConsumerGroup() throws Exception {
        config.setConsumerGroup(null);
        setConfigField(connector, config);

        assertEquals("test-eventhub", connector.getSourceName());
    }

    @Test
    @DisplayName("Initialize throws ConnectorException for unsupported auth type")
    void initializeThrowsForUnsupportedAuth() throws Exception {
        AuthenticationConfig authConfig = new AuthenticationConfig();
        authConfig.setType(AuthenticationType.SASL_PLAIN);  // Not supported for Event Hubs
        config.setAuth(authConfig);

        assertThrows(ConnectorException.class, () -> {
            connector.initialize(config);
        });
    }

    /**
     * Helper method to set the config field via reflection.
     */
    private void setConfigField(EventHubsConnector connector, MessageSystemConfig config) throws Exception {
        Field field = EventHubsConnector.class.getDeclaredField("config");
        field.setAccessible(true);
        field.set(connector, config);
    }

    /**
     * Helper method to set the consumerClient field via reflection.
     */
    private void setConsumerClientField(EventHubsConnector connector, EventHubConsumerClient client) throws Exception {
        Field field = EventHubsConnector.class.getDeclaredField("consumerClient");
        field.setAccessible(true);
        field.set(connector, client);
    }

    /**
     * Helper method to set the partitionIds field via reflection.
     */
    private void setPartitionIdsField(EventHubsConnector connector, List<String> partitionIds) throws Exception {
        Field field = EventHubsConnector.class.getDeclaredField("partitionIds");
        field.setAccessible(true);
        field.set(connector, partitionIds);
    }
}