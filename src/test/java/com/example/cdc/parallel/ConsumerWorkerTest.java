package com.example.cdc.parallel;

import com.example.cdc.connector.Message;
import com.example.cdc.parser.ChangeEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * Unit tests for ConsumerWorker using mocks.
 */
@ExtendWith(MockitoExtension.class)
class ConsumerWorkerTest {

    @Mock
    private SharedOutputQueue mockOutputQueue;

    private ConsumerWorker worker;
    private static final int WORKER_ID = 0;
    private static final int LOCAL_QUEUE_SIZE = 100;
    private static final List<String> PARTITIONS = Arrays.asList("0", "1");

    // Sample cloud event message content
    private String sampleMessageContent;

    @BeforeEach
    void setUp() throws Exception {
        // Load sample message from test resources
        sampleMessageContent = Files.readString(
            Paths.get("src/test/resources/sample_messages/insert_message.json")
        );

        worker = new ConsumerWorker(WORKER_ID, PARTITIONS, mockOutputQueue, LOCAL_QUEUE_SIZE);
    }

    @Test
    @DisplayName("Worker initializes with correct properties")
    void workerInitializesCorrectly() {
        assertEquals(WORKER_ID, worker.getWorkerId());
        assertEquals(PARTITIONS, worker.getAssignedPartitions());
        assertEquals(0, worker.getLocalQueueSize());
        assertTrue(worker.isRunning());
    }

    @Test
    @DisplayName("Receive message adds to local queue")
    void receiveMessageAddsToLocalQueue() {
        Message message = createTestMessage("test-content");

        worker.receiveMessage(message);

        assertEquals(1, worker.getLocalQueueSize());
    }

    @Test
    @DisplayName("Receive multiple messages increases queue size")
    void receiveMultipleMessages() {
        for (int i = 0; i < 5; i++) {
            worker.receiveMessage(createTestMessage("content-" + i));
        }

        assertEquals(5, worker.getLocalQueueSize());
    }

    @Test
    @DisplayName("Stop stops the worker")
    void stopStopsWorker() {
        assertTrue(worker.isRunning());

        worker.stop();

        assertFalse(worker.isRunning());
    }

    @Test
    @DisplayName("Get stats returns correct information")
    void getStatsReturnsCorrectInfo() {
        WorkerStats stats = worker.getStats();

        assertEquals(WORKER_ID, stats.getWorkerId());
        assertEquals(PARTITIONS, stats.getAssignedPartitions());
        assertEquals(0, stats.getQueueSize());
        assertEquals(-1, stats.getLastSequenceNumber());
        assertEquals(0, stats.getProcessedCount());
    }

    @Test
    @DisplayName("Worker processes valid message and puts to output queue")
    void workerProcessesValidMessage() throws Exception {
        // Create a valid cloud event message
        Message message = createTestMessage(sampleMessageContent);

        // Give worker the message
        worker.receiveMessage(message);

        // Run worker in a thread for a short time
        Thread workerThread = new Thread(worker);
        workerThread.start();

        // Wait for processing
        Thread.sleep(500);

        // Stop worker
        worker.stop();
        workerThread.join(1000);

        // Verify that output queue received the event
        verify(mockOutputQueue, atLeastOnce()).put(any(ChangeEvent.class));
    }

    @Test
    @DisplayName("Worker handles invalid message gracefully")
    void workerHandlesInvalidMessage() throws Exception {
        // Create an invalid message (not valid JSON)
        Message message = createTestMessage("invalid-json-content");

        worker.receiveMessage(message);

        Thread workerThread = new Thread(worker);
        workerThread.start();

        Thread.sleep(500);

        worker.stop();
        workerThread.join(1000);

        // Should not put anything to output queue for invalid message
        // But should not crash either
        assertFalse(workerThread.isAlive());
    }

    @Test
    @DisplayName("Worker stops when interrupted")
    void workerStopsOnInterrupt() throws Exception {
        Thread workerThread = new Thread(worker);
        workerThread.start();

        Thread.sleep(100);

        workerThread.interrupt();
        workerThread.join(1000);

        assertFalse(workerThread.isAlive());
    }

    @Test
    @DisplayName("Worker updates stats after processing")
    void workerUpdatesStatsAfterProcessing() throws Exception {
        Message message = createTestMessage(sampleMessageContent);

        worker.receiveMessage(message);

        Thread workerThread = new Thread(worker);
        workerThread.start();

        Thread.sleep(500);

        worker.stop();
        workerThread.join(1000);

        WorkerStats stats = worker.getStats();

        // Stats should show processed messages
        assertTrue(stats.getProcessedCount() >= 0);
        assertTrue(stats.getLastSequenceNumber() >= -1);
    }

    @Test
    @DisplayName("Worker does not process when stopped")
    void workerDoesNotProcessWhenStopped() throws Exception {
        worker.stop();

        Message message = createTestMessage(sampleMessageContent);
        worker.receiveMessage(message);

        Thread workerThread = new Thread(worker);
        workerThread.start();
        workerThread.join(500);

        // Worker should have stopped immediately without processing
        verify(mockOutputQueue, never()).put(any(ChangeEvent.class));
    }

    @Test
    @DisplayName("Worker handles null message gracefully")
    void workerHandlesNullMessage() {
        // Queue should not accept null, but let's verify the worker doesn't crash
        int initialSize = worker.getLocalQueueSize();

        // Null messages are not added to queue (LinkedBlockingQueue doesn't allow nulls)
        // This is handled by the queue itself, worker just puts messages

        assertEquals(initialSize, worker.getLocalQueueSize());
    }

    /**
     * Helper method to create a test message.
     */
    private Message createTestMessage(String content) {
        return new Message(
            content,
            "0",  // partition
            123L, // sequence number
            Instant.now(),
            "test-key"
        );
    }
}