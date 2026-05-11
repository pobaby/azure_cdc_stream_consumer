package com.example.cdc.parallel;

import lombok.Data;

import java.time.Instant;
import java.util.List;

/**
 * Statistics for a consumer worker.
 */
@Data
public class WorkerStats {

    private final int workerId;
    private final List<String> assignedPartitions;
    private final int queueSize;
    private final long lastSequenceNumber;
    private final long processedCount;
    private final Instant lastProcessedTime;

    public WorkerStats(int workerId, List<String> assignedPartitions,
                       int queueSize, long lastSequenceNumber, long processedCount) {
        this.workerId = workerId;
        this.assignedPartitions = assignedPartitions;
        this.queueSize = queueSize;
        this.lastSequenceNumber = lastSequenceNumber;
        this.processedCount = processedCount;
        this.lastProcessedTime = Instant.now();
    }
}