package com.example.cdc.parallel;

import com.example.cdc.parser.ChangeEvent;
import com.example.cdc.parser.OperationType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for SharedOutputQueue.
 */
class SharedOutputQueueTest {

    private SharedOutputQueue queue;
    private static final int CAPACITY = 10;

    @BeforeEach
    void setUp() {
        queue = new SharedOutputQueue(CAPACITY);
    }

    @Test
    @DisplayName("Create queue with specified capacity")
    void createQueueWithCapacity() {
        assertEquals(CAPACITY, queue.remainingCapacity() + queue.size());
    }

    @Test
    @DisplayName("Put and poll event")
    void putAndPollEvent() throws InterruptedException {
        ChangeEvent event = createTestEvent();

        queue.put(event);

        assertEquals(1, queue.size());
        assertFalse(queue.isEmpty());

        ChangeEvent polled = queue.poll(100);
        assertNotNull(polled);
        assertEquals(event.getEventId(), polled.getEventId());
        assertEquals(0, queue.size());
    }

    @Test
    @DisplayName("Drain batch of events")
    void drainBatch() throws InterruptedException {
        for (int i = 0; i < 5; i++) {
            queue.put(createTestEvent("event-" + i));
        }

        List<ChangeEvent> batch = queue.drainBatch(3);

        assertEquals(3, batch.size());
        assertEquals(2, queue.size());
    }

    @Test
    @DisplayName("Drain more than available")
    void drainMoreThanAvailable() throws InterruptedException {
        queue.put(createTestEvent("event-1"));

        List<ChangeEvent> batch = queue.drainBatch(10);

        assertEquals(1, batch.size());
        assertEquals(0, queue.size());
    }

    @Test
    @DisplayName("Queue becomes full")
    void queueBecomesFull() throws InterruptedException {
        for (int i = 0; i < CAPACITY; i++) {
            queue.put(createTestEvent("event-" + i));
        }

        assertTrue(queue.isFull());
        assertEquals(0, queue.remainingCapacity());
    }

    @Test
    @DisplayName("Clear queue")
    void clearQueue() throws InterruptedException {
        for (int i = 0; i < 5; i++) {
            queue.put(createTestEvent("event-" + i));
        }

        assertEquals(5, queue.size());

        queue.clear();

        assertEquals(0, queue.size());
        assertTrue(queue.isEmpty());
    }

    @Test
    @DisplayName("Poll with timeout returns null when empty")
    void pollWithTimeoutReturnsNull() throws InterruptedException {
        ChangeEvent event = queue.poll(50);
        assertNull(event);
    }

    // Helper method

    private ChangeEvent createTestEvent() {
        return createTestEvent("test-event");
    }

    private ChangeEvent createTestEvent(String eventId) {
        ChangeEvent event = new ChangeEvent();
        event.setEventId(eventId);
        event.setEventTime(Instant.now());
        event.setOperation(OperationType.INS);
        event.setDatabase("test_db");
        event.setSchema("dbo");
        event.setTableName("TestTable");

        Map<String, Object> primaryKey = new HashMap<>();
        primaryKey.put("id", 1);
        event.setPrimaryKey(primaryKey);

        Map<String, Object> data = new HashMap<>();
        data.put("id", 1);
        data.put("name", "Test");
        event.setData(data);

        return event;
    }
}