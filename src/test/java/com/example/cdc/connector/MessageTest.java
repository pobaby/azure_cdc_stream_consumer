package com.example.cdc.connector;

import com.example.cdc.faulttolerance.Checkpoint;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for Message class.
 */
class MessageTest {

    @Test
    @DisplayName("Create message with all parameters")
    void createMessageWithAllParameters() {
        Instant now = Instant.now();
        Message message = new Message("test-content", "partition-0", 100L, now, "key-1");

        assertEquals("test-content", message.getRawContent());
        assertEquals("partition-0", message.getPartitionId());
        assertEquals(100L, message.getSequenceNumber());
        assertEquals(now, message.getEnqueuedTime());
        assertEquals("key-1", message.getPartitionKey());
    }

    @Test
    @DisplayName("Create message without partition key")
    void createMessageWithoutPartitionKey() {
        Instant now = Instant.now();
        Message message = new Message("test-content", "partition-0", 100L, now);

        assertEquals("test-content", message.getRawContent());
        assertEquals("partition-0", message.getPartitionId());
        assertEquals(100L, message.getSequenceNumber());
        assertEquals(now, message.getEnqueuedTime());
        assertNull(message.getPartitionKey());
    }

    @Test
    @DisplayName("Get raw content")
    void getRawContent() {
        Message message = new Message("content-test", "p0", 1L, Instant.now());
        assertEquals("content-test", message.getRawContent());
    }

    @Test
    @DisplayName("Get partition ID")
    void getPartitionId() {
        Message message = new Message("content", "partition-1", 1L, Instant.now());
        assertEquals("partition-1", message.getPartitionId());
    }

    @Test
    @DisplayName("Get sequence number")
    void getSequenceNumber() {
        Message message = new Message("content", "p0", 12345L, Instant.now());
        assertEquals(12345L, message.getSequenceNumber());
    }

    @Test
    @DisplayName("Get enqueued time")
    void getEnqueuedTime() {
        Instant time = Instant.parse("2024-01-01T10:00:00Z");
        Message message = new Message("content", "p0", 1L, time);
        assertEquals(time, message.getEnqueuedTime());
    }

    @Test
    @DisplayName("Get partition key when set")
    void getPartitionKeyWhenSet() {
        Message message = new Message("content", "p0", 1L, Instant.now(), "my-key");
        assertEquals("my-key", message.getPartitionKey());
    }

    @Test
    @DisplayName("Get partition key when not set")
    void getPartitionKeyWhenNotSet() {
        Message message = new Message("content", "p0", 1L, Instant.now());
        assertNull(message.getPartitionKey());
    }

    @Test
    @DisplayName("Convert to checkpoint for Event Hubs")
    void toCheckpointForEventHubs() {
        Instant enqueuedTime = Instant.parse("2024-01-01T10:00:00Z");
        Message message = new Message("content", "partition-0", 100L, enqueuedTime);

        Checkpoint checkpoint = message.toCheckpoint("EVENT_HUBS", "test-hub");

        assertEquals("EVENT_HUBS", checkpoint.getSourceType());
        assertEquals("test-hub", checkpoint.getSourceName());
        assertEquals("partition-0", checkpoint.getPartitionId());
        assertEquals(100L, checkpoint.getSequenceNumber());
        assertEquals(enqueuedTime, checkpoint.getEnqueuedTime());
        assertNotNull(checkpoint.getSavedTime());
    }

    @Test
    @DisplayName("Convert to checkpoint for Kafka")
    void toCheckpointForKafka() {
        Instant enqueuedTime = Instant.parse("2024-01-01T12:00:00Z");
        Message message = new Message("content", "0", 200L, enqueuedTime);

        Checkpoint checkpoint = message.toCheckpoint("KAFKA", "test-topic");

        assertEquals("KAFKA", checkpoint.getSourceType());
        assertEquals("test-topic", checkpoint.getSourceName());
        assertEquals("0", checkpoint.getPartitionId());
        assertEquals(200L, checkpoint.getSequenceNumber());
        assertEquals(enqueuedTime, checkpoint.getEnqueuedTime());
        assertNotNull(checkpoint.getSavedTime());
    }

    @Test
    @DisplayName("Convert to checkpoint saves current time")
    void toCheckpointSavesCurrentTime() {
        Instant before = Instant.now();
        Message message = new Message("content", "p0", 1L, Instant.now());

        Checkpoint checkpoint = message.toCheckpoint("EVENT_HUBS", "hub");

        Instant after = Instant.now();
        // SavedTime should be between before and after
        assertTrue(checkpoint.getSavedTime().isAfter(before.minusSeconds(1)));
        assertTrue(checkpoint.getSavedTime().isBefore(after.plusSeconds(1)));
    }

    @Test
    @DisplayName("Message with null content")
    void messageWithNullContent() {
        Message message = new Message(null, "p0", 1L, Instant.now());
        assertNull(message.getRawContent());
    }

    @Test
    @DisplayName("Message with empty content")
    void messageWithEmptyContent() {
        Message message = new Message("", "p0", 1L, Instant.now());
        assertEquals("", message.getRawContent());
    }

    @Test
    @DisplayName("Message with large sequence number")
    void messageWithLargeSequenceNumber() {
        Message message = new Message("content", "p0", Long.MAX_VALUE, Instant.now());
        assertEquals(Long.MAX_VALUE, message.getSequenceNumber());
    }

    @Test
    @DisplayName("Message with zero sequence number")
    void messageWithZeroSequenceNumber() {
        Message message = new Message("content", "p0", 0L, Instant.now());
        assertEquals(0L, message.getSequenceNumber());
    }
}