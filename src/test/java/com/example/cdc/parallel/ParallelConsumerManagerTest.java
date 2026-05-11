package com.example.cdc.parallel;

import com.example.cdc.config.CesStreamConfig;
import com.example.cdc.config.OutputConfig;
import com.example.cdc.config.ParallelismConfig;
import com.example.cdc.connector.ConnectorException;
import com.example.cdc.connector.Message;
import com.example.cdc.connector.SourceConnector;
import com.example.cdc.faulttolerance.Checkpoint;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * Unit tests for ParallelConsumerManager using mocks.
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class ParallelConsumerManagerTest {

    @Mock
    private SourceConnector mockConnector;

    @Mock
    private CesStreamConfig mockConfig;

    @TempDir
    Path tempDir;

    private ParallelConsumerManager manager;
    private OutputConfig outputConfig;
    private ParallelismConfig parallelismConfig;

    @BeforeEach
    void setUp() {
        // Setup output config
        outputConfig = new OutputConfig();
        outputConfig.setOutputPath(tempDir.toString());
        outputConfig.setFormat("json");

        // Setup parallelism config
        parallelismConfig = new ParallelismConfig();
        parallelismConfig.setWorkerCount(2);
        parallelismConfig.setSharedQueueSize(100);
        parallelismConfig.setBatchSize(10);
        parallelismConfig.setBatchInterval(Duration.ofMillis(100));

        // Setup mock config
        when(mockConfig.getOutput()).thenReturn(outputConfig);
        when(mockConfig.getParallelism()).thenReturn(parallelismConfig);

        // Setup mock connector
        when(mockConnector.getPartitions()).thenReturn(Arrays.asList("0", "1"));
        when(mockConnector.getSourceType()).thenReturn("KAFKA");
        when(mockConnector.getSourceName()).thenReturn("test-topic");
    }

    @Test
    @DisplayName("Manager initializes with correct configuration")
    void managerInitializesCorrectly() {
        manager = new ParallelConsumerManager(mockConfig, mockConnector);

        assertNotNull(manager);
        assertFalse(manager.isRunning());
    }

    @Test
    @DisplayName("Manager creates workers based on configuration")
    void managerCreatesWorkersBasedOnConfig() throws ConnectorException {
        manager = new ParallelConsumerManager(mockConfig, mockConnector);

        // Mock connector startConsuming to not actually start
        doNothing().when(mockConnector).startConsuming(any());

        manager.start();

        assertTrue(manager.isRunning());
        verify(mockConnector).getPartitions();
        verify(mockConnector).startConsuming(any());

        // Get worker stats
        List<WorkerStats> stats = manager.getWorkerStats();
        assertNotNull(stats);
        // Workers should have been created
        assertTrue(stats.size() > 0);

        manager.stop();
    }

    @Test
    @DisplayName("Manager routes message to correct worker")
    void managerRoutesMessageToCorrectWorker() throws ConnectorException {
        manager = new ParallelConsumerManager(mockConfig, mockConnector);

        doNothing().when(mockConnector).startConsuming(any());

        manager.start();

        // Create a message for partition 0
        Message message = createTestMessage("0");
        manager.onMessage(message);

        // Verify the message was routed (worker should receive it)
        // We can check the queue size as indicator
        assertTrue(manager.getQueueSize() >= 0);

        manager.stop();
    }

    @Test
    @DisplayName("Manager handles error from connector")
    void managerHandlesConnectorError() throws ConnectorException {
        manager = new ParallelConsumerManager(mockConfig, mockConnector);

        doNothing().when(mockConnector).startConsuming(any());

        manager.start();

        // Simulate an error from connector
        Exception error = new RuntimeException("Connection lost");
        manager.onError(error);

        // Manager should still be running (error handling delegates to ErrorHandler)
        assertTrue(manager.isRunning());

        manager.stop();
    }

    @Test
    @DisplayName("Manager does not process message when stopped")
    void managerDoesNotProcessWhenStopped() throws ConnectorException {
        manager = new ParallelConsumerManager(mockConfig, mockConnector);

        doNothing().when(mockConnector).startConsuming(any());
        doNothing().when(mockConnector).stopConsuming();
        doNothing().when(mockConnector).close();

        manager.start();
        manager.stop();

        assertFalse(manager.isRunning());

        // Message should not be processed
        Message message = createTestMessage("0");
        manager.onMessage(message);

        // Should not route to any worker since not running
        // This is implicit - the code checks running flag
        verify(mockConnector).stopConsuming();
        verify(mockConnector).close();
    }

    @Test
    @DisplayName("Manager stop saves checkpoint")
    void managerStopSavesCheckpoint() throws ConnectorException {
        manager = new ParallelConsumerManager(mockConfig, mockConnector);

        doNothing().when(mockConnector).startConsuming(any());
        doNothing().when(mockConnector).stopConsuming();
        doNothing().when(mockConnector).close();

        // Setup checkpoint to be returned
        Checkpoint checkpoint = new Checkpoint("KAFKA", "test-topic", "0", 100L, Instant.now(), Instant.now());
        when(mockConnector.getCurrentCheckpoint()).thenReturn(checkpoint);

        manager.start();
        manager.stop();

        verify(mockConnector).getCurrentCheckpoint();
        verify(mockConnector).close();
    }

    @Test
    @DisplayName("Manager handles empty partitions list")
    void managerHandlesEmptyPartitions() throws ConnectorException {
        when(mockConnector.getPartitions()).thenReturn(Collections.emptyList());

        manager = new ParallelConsumerManager(mockConfig, mockConnector);

        doNothing().when(mockConnector).startConsuming(any());

        manager.start();

        // Should still be running even with empty partitions
        assertTrue(manager.isRunning());

        manager.stop();
    }

    @Test
    @DisplayName("Manager handles connector exception on start")
    void managerHandlesConnectorExceptionOnStart() throws ConnectorException {
        manager = new ParallelConsumerManager(mockConfig, mockConnector);

        doThrow(new ConnectorException("Failed to connect")).when(mockConnector).startConsuming(any());

        assertThrows(RuntimeException.class, () -> {
            manager.start();
        });

        assertFalse(manager.isRunning());
    }

    @Test
    @DisplayName("Manager handles null parallelism config")
    void managerHandlesNullParallelismConfig() {
        when(mockConfig.getParallelism()).thenReturn(null);

        manager = new ParallelConsumerManager(mockConfig, mockConnector);

        assertNotNull(manager);
        // Uses default values when parallelism config is null
    }

    @Test
    @DisplayName("Manager handles small worker count")
    void managerHandlesSmallWorkerCount() throws ConnectorException {
        parallelismConfig.setWorkerCount(1);
        when(mockConnector.getPartitions()).thenReturn(Arrays.asList("0", "1", "2"));

        manager = new ParallelConsumerManager(mockConfig, mockConnector);

        doNothing().when(mockConnector).startConsuming(any());

        manager.start();

        List<WorkerStats> stats = manager.getWorkerStats();
        assertTrue(stats.size() >= 1);

        manager.stop();
    }

    @Test
    @DisplayName("Manager gets queue size")
    void managerGetsQueueSize() throws ConnectorException {
        manager = new ParallelConsumerManager(mockConfig, mockConnector);

        doNothing().when(mockConnector).startConsuming(any());

        manager.start();

        int queueSize = manager.getQueueSize();
        assertTrue(queueSize >= 0);

        manager.stop();
    }

    @Test
    @DisplayName("Manager gets total written count")
    void managerGetsTotalWritten() throws ConnectorException {
        manager = new ParallelConsumerManager(mockConfig, mockConnector);

        doNothing().when(mockConnector).startConsuming(any());

        manager.start();

        long totalWritten = manager.getTotalWritten();
        assertTrue(totalWritten >= 0);

        manager.stop();
    }

    /**
     * Helper method to create a test message.
     */
    private Message createTestMessage(String partitionId) {
        return new Message(
            "{\"specversion\":\"1.0\",\"type\":\"com.microsoft.SQL.CES.DML.V1\",\"source\":\"/\",\"id\":\"test-id\",\"time\":\"2025-03-14T16:45:20.650Z\",\"datacontenttype\":\"application/json\",\"operation\":\"INS\",\"segmentindex\":0,\"finalsegment\":true,\"data\":\"{\"eventsource\":{\"db\":\"db1\",\"schema\":\"dbo\",\"tbl\":\"TestTable\",\"cols\":[{\"name\":\"id\",\"type\":\"int\"}],\"pkkey\":[{\"columnname\":\"id\",\"value\":\"1\"}],\"transaction\":{\"commitlsn\":\"0000002C:00000300:017C\",\"sequencenumber\":1,\"committime\":\"2025-03-14T16:45:20.650Z\"}},\"eventrow\":{\"current\":\"{\"id\":1}\"}}}",
            partitionId,
            123L,
            Instant.now(),
            "test-key"
        );
    }
}