package com.example.cdc.faulttolerance;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for CheckpointManager.
 */
class CheckpointManagerTest {

    private CheckpointManager checkpointManager;

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        checkpointManager = new CheckpointManager(tempDir);
    }

    @Test
    @DisplayName("Initialize with empty checkpoint")
    void initializeWithEmptyCheckpoint() {
        assertFalse(checkpointManager.hasCheckpoint());
        assertNull(checkpointManager.getCurrentCheckpoint());
    }

    @Test
    @DisplayName("Save and load checkpoint")
    void saveAndLoadCheckpoint() throws CheckpointException {
        Checkpoint checkpoint = createTestCheckpoint("EVENT_HUBS", "test-hub", "partition-0", 100);

        checkpointManager.saveCheckpoint(checkpoint);

        assertTrue(checkpointManager.hasCheckpoint());
        Checkpoint loaded = checkpointManager.getCurrentCheckpoint();
        assertNotNull(loaded);
        assertEquals("EVENT_HUBS", loaded.getSourceType());
        assertEquals("test-hub", loaded.getSourceName());
        assertEquals("partition-0", loaded.getPartitionId());
        assertEquals(100, loaded.getSequenceNumber());
    }

    @Test
    @DisplayName("Update checkpoint")
    void updateCheckpoint() throws CheckpointException {
        Checkpoint checkpoint1 = createTestCheckpoint("EVENT_HUBS", "test-hub", "partition-0", 100);
        checkpointManager.saveCheckpoint(checkpoint1);

        Checkpoint checkpoint2 = createTestCheckpoint("EVENT_HUBS", "test-hub", "partition-0", 200);
        checkpointManager.saveCheckpoint(checkpoint2);

        Checkpoint current = checkpointManager.getCurrentCheckpoint();
        assertEquals(200, current.getSequenceNumber());
    }

    @Test
    @DisplayName("Clear checkpoint")
    void clearCheckpoint() throws CheckpointException {
        Checkpoint checkpoint = createTestCheckpoint("EVENT_HUBS", "test-hub", "partition-0", 100);
        checkpointManager.saveCheckpoint(checkpoint);

        assertTrue(checkpointManager.hasCheckpoint());

        checkpointManager.clearCheckpoint();

        assertFalse(checkpointManager.hasCheckpoint());
        assertNull(checkpointManager.getCurrentCheckpoint());
    }

    @Test
    @DisplayName("Save last successful checkpoint for recovery")
    void saveLastSuccessfulCheckpoint() throws CheckpointException {
        Checkpoint checkpoint = createTestCheckpoint("EVENT_HUBS", "test-hub", "partition-0", 100);

        checkpointManager.saveLastSuccessfulCheckpoint(checkpoint);

        // Load the last successful checkpoint
        Checkpoint loaded = checkpointManager.loadLastSuccessfulCheckpoint();
        assertNotNull(loaded);
        assertEquals(100, loaded.getSequenceNumber());
    }

    @Test
    @DisplayName("Periodic save is non-blocking")
    void periodicSaveIsNonBlocking() throws InterruptedException {
        Checkpoint checkpoint = createTestCheckpoint("EVENT_HUBS", "test-hub", "partition-0", 100);

        // Periodic save should complete asynchronously
        checkpointManager.periodicSave(checkpoint);

        // Wait for async save
        Thread.sleep(100);

        assertTrue(checkpointManager.hasCheckpoint());
    }

    @Test
    @DisplayName("Checkpoint validation")
    void checkpointValidation() {
        Checkpoint validCheckpoint = createTestCheckpoint("EVENT_HUBS", "test-hub", "partition-0", 100);
        assertTrue(validCheckpoint.isValid());

        // Invalid checkpoint with null source type
        Checkpoint invalidCheckpoint = new Checkpoint();
        assertFalse(invalidCheckpoint.isValid());

        // Invalid checkpoint with empty partition
        Checkpoint invalidCheckpoint2 = new Checkpoint("EVENT_HUBS", "test-hub", "", 100, Instant.now(), Instant.now());
        assertFalse(invalidCheckpoint2.isValid());
    }

    @Test
    @DisplayName("Checkpoint file persisted on disk")
    void checkpointFilePersisted() throws CheckpointException, IOException {
        Checkpoint checkpoint = createTestCheckpoint("EVENT_HUBS", "test-hub", "partition-0", 100);
        checkpointManager.saveCheckpoint(checkpoint);

        Path checkpointFile = tempDir.resolve("checkpoint.json");
        assertTrue(checkpointFile.toFile().exists());

        String content = Files.readString(checkpointFile);
        assertTrue(content.contains("EVENT_HUBS"));
        assertTrue(content.contains("test-hub"));
        assertTrue(content.contains("partition-0"));
    }

    @Test
    @DisplayName("Reload checkpoint after restart")
    void reloadCheckpointAfterRestart() throws CheckpointException {
        Checkpoint checkpoint = createTestCheckpoint("KAFKA", "test-topic", "0", 500);

        checkpointManager.saveCheckpoint(checkpoint);

        // Create new manager (simulates restart)
        CheckpointManager newManager = new CheckpointManager(tempDir);

        assertTrue(newManager.hasCheckpoint());
        Checkpoint loaded = newManager.getCurrentCheckpoint();
        assertEquals("KAFKA", loaded.getSourceType());
        assertEquals("test-topic", loaded.getSourceName());
        assertEquals(500, loaded.getSequenceNumber());
    }

    // Helper method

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
}