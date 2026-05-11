package com.example.cdc.config;

import lombok.Data;

import java.time.Duration;

/**
 * Parallelism configuration for high throughput consumption.
 */
@Data
public class ParallelismConfig {

    /**
     * Number of consumer worker threads.
     * Default: 4, recommended to match CPU cores.
     */
    private int workerCount = 4;

    /**
     * Size of local queue for each worker.
     * Default: 1000 messages.
     */
    private int localQueueSize = 1000;

    /**
     * Size of shared output queue.
     * Default: 5000 messages.
     */
    private int sharedQueueSize = 5000;

    /**
     * Batch size for output writing.
     * Default: 100 events per batch.
     */
    private int batchSize = 100;

    /**
     * Batch write interval.
     * Default: 1 second.
     */
    private Duration batchInterval = Duration.ofSeconds(1);

    /**
     * Checkpoint save interval.
     * Default: 1 minute.
     */
    private Duration checkpointInterval = Duration.ofMinutes(1);

    /**
     * Number of events processed before saving checkpoint.
     * Default: 1000 events.
     */
    private int checkpointEventCount = 1000;
}