package com.example.cdc.parallel;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for WorkerStats.
 */
class WorkerStatsTest {

    @Test
    @DisplayName("Create WorkerStats with all parameters")
    void createWorkerStats() {
        Instant now = Instant.now();
        WorkerStats stats = new WorkerStats(1, List.of("0", "1"), 10, 100, 50);

        assertEquals(1, stats.getWorkerId());
        assertEquals(List.of("0", "1"), stats.getAssignedPartitions());
        assertEquals(10, stats.getQueueSize());
        assertEquals(100, stats.getLastSequenceNumber());
        assertEquals(50, stats.getProcessedCount());
    }

    @Test
    @DisplayName("WorkerStats getters work correctly")
    void workerStatsGetters() {
        WorkerStats stats = new WorkerStats(2, List.of("partition-0"), 5, 200, 100);

        assertEquals(2, stats.getWorkerId());
        assertEquals(1, stats.getAssignedPartitions().size());
        assertEquals("partition-0", stats.getAssignedPartitions().get(0));
        assertEquals(5, stats.getQueueSize());
        assertEquals(200, stats.getLastSequenceNumber());
        assertEquals(100, stats.getProcessedCount());
        assertNotNull(stats.getLastProcessedTime());
    }
}