package com.example.cdc.faulttolerance;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for Checkpoint - additional coverage.
 */
class CheckpointAdditionalTest {

    @Test
    @DisplayName("Checkpoint with all fields")
    void checkpointAllFields() {
        Instant now = Instant.now();
        Checkpoint checkpoint = new Checkpoint(
            "KAFKA",
            "test-topic",
            "0",
            100L,
            now,
            now
        );

        assertEquals("KAFKA", checkpoint.getSourceType());
        assertEquals("test-topic", checkpoint.getSourceName());
        assertEquals("0", checkpoint.getPartitionId());
        assertEquals(100L, checkpoint.getSequenceNumber());
        assertNotNull(checkpoint.getEnqueuedTime());
        assertNotNull(checkpoint.getSavedTime());
    }

    @Test
    @DisplayName("Checkpoint default constructor")
    void checkpointDefaultConstructor() {
        Checkpoint checkpoint = new Checkpoint();
        assertNull(checkpoint.getSourceType());
        assertNull(checkpoint.getSourceName());
        assertNull(checkpoint.getPartitionId());
        assertEquals(0L, checkpoint.getSequenceNumber());
    }

    @Test
    @DisplayName("Checkpoint isValid returns false for empty source type")
    void checkpointInvalidSourceType() {
        Checkpoint checkpoint = new Checkpoint(
            "",
            "test-topic",
            "0",
            100L,
            Instant.now(),
            Instant.now()
        );
        assertFalse(checkpoint.isValid());
    }

    @Test
    @DisplayName("Checkpoint isValid returns false for empty partition")
    void checkpointInvalidPartition() {
        Checkpoint checkpoint = new Checkpoint(
            "KAFKA",
            "test-topic",
            "",
            100L,
            Instant.now(),
            Instant.now()
        );
        assertFalse(checkpoint.isValid());
    }

    @Test
    @DisplayName("Checkpoint isValid returns true for valid data")
    void checkpointValid() {
        Checkpoint checkpoint = new Checkpoint(
            "KAFKA",
            "test-topic",
            "0",
            100L,
            Instant.now(),
            Instant.now()
        );
        assertTrue(checkpoint.isValid());
    }

    @Test
    @DisplayName("Checkpoint setters work")
    void checkpointSetters() {
        Checkpoint checkpoint = new Checkpoint();
        checkpoint.setSourceType("EVENT_HUBS");
        checkpoint.setSourceName("test-hub");
        checkpoint.setPartitionId("partition-0");
        checkpoint.setSequenceNumber(50L);
        checkpoint.setEnqueuedTime(Instant.now());
        checkpoint.setSavedTime(Instant.now());

        assertEquals("EVENT_HUBS", checkpoint.getSourceType());
        assertEquals("test-hub", checkpoint.getSourceName());
        assertEquals("partition-0", checkpoint.getPartitionId());
        assertEquals(50L, checkpoint.getSequenceNumber());
        assertNotNull(checkpoint.getEnqueuedTime());
        assertNotNull(checkpoint.getSavedTime());
    }

    @Test
    @DisplayName("Checkpoint withSavedTime creates new checkpoint")
    void checkpointWithSavedTime() {
        Instant originalTime = Instant.now();
        Checkpoint original = new Checkpoint(
            "KAFKA",
            "test-topic",
            "0",
            100L,
            originalTime,
            originalTime
        );

        Instant newTime = Instant.now().plusSeconds(60);
        Checkpoint updated = original.withSavedTime(newTime);

        assertEquals(original.getSourceType(), updated.getSourceType());
        assertEquals(original.getSourceName(), updated.getSourceName());
        assertEquals(original.getPartitionId(), updated.getPartitionId());
        assertEquals(original.getSequenceNumber(), updated.getSequenceNumber());
        assertEquals(original.getEnqueuedTime(), updated.getEnqueuedTime());
        assertEquals(newTime, updated.getSavedTime());
    }
}