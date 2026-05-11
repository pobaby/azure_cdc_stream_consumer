package com.example.cdc.parallel;

import com.example.cdc.config.CesStreamConfig;
import com.example.cdc.config.OutputConfig;
import com.example.cdc.config.ParallelismConfig;
import com.example.cdc.connector.ConnectorException;
import com.example.cdc.connector.Message;
import com.example.cdc.connector.MessageListener;
import com.example.cdc.connector.SourceConnector;
import com.example.cdc.faulttolerance.Checkpoint;
import com.example.cdc.faulttolerance.CheckpointException;
import com.example.cdc.faulttolerance.CheckpointManager;
import com.example.cdc.parser.CloudEventParser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Manages parallel consumption from multiple partitions.
 * Coordinates workers, checkpoint management, and batch output writing.
 */
public class ParallelConsumerManager implements MessageListener {

    private static final Logger log = LoggerFactory.getLogger(ParallelConsumerManager.class);
    private static final int DEFAULT_WORKER_COUNT = 4;
    private static final int DEFAULT_QUEUE_CAPACITY = 5000;
    private static final int DEFAULT_BATCH_SIZE = 100;
    private static final Duration DEFAULT_BATCH_INTERVAL = Duration.ofSeconds(1);

    private final int workerCount;
    private final ExecutorService workerPool;
    private final List<ConsumerWorker> workers;
    private final SharedOutputQueue outputQueue;
    private final BatchOutputWriter batchWriter;
    private final CheckpointManager checkpointManager;
    private final SourceConnector connector;

    private volatile boolean running = false;

    public ParallelConsumerManager(CesStreamConfig config, SourceConnector connector) {
        this.connector = connector;

        // Parse parallelism configuration
        ParallelismConfig parallelism = config.getParallelism();
        this.workerCount = determineWorkerCount(parallelism);
        int queueCapacity = parallelism != null && parallelism.getSharedQueueSize() > 0 ?
            parallelism.getSharedQueueSize() : DEFAULT_QUEUE_CAPACITY;
        int batchSize = parallelism != null && parallelism.getBatchSize() > 0 ?
            parallelism.getBatchSize() : DEFAULT_BATCH_SIZE;
        Duration batchInterval = parallelism != null && parallelism.getBatchInterval() != null ?
            parallelism.getBatchInterval() : DEFAULT_BATCH_INTERVAL;

        // Initialize components
        this.workerPool = Executors.newFixedThreadPool(workerCount + 2);
        this.workers = new ArrayList<>(workerCount);
        this.outputQueue = new SharedOutputQueue(queueCapacity);

        // Initialize output handler with config
        OutputConfig outputConfig = config.getOutput();
        this.batchWriter = new BatchOutputWriter(outputQueue, outputConfig, batchSize, batchInterval);

        // Initialize checkpoint manager
        this.checkpointManager = new CheckpointManager(Paths.get(outputConfig.getOutputPath()));

        log.info("ParallelConsumerManager initialized with {} workers", workerCount);
    }

    /**
     * Determine worker count based on configuration and CPU cores.
     */
    private int determineWorkerCount(ParallelismConfig parallelism) {
        int configured = parallelism != null && parallelism.getWorkerCount() > 0 ?
            parallelism.getWorkerCount() : DEFAULT_WORKER_COUNT;
        return Math.min(configured, Runtime.getRuntime().availableProcessors());
    }

    /**
     * Start parallel consumption.
     */
    public void start() {
        running = true;

        // Get partitions from connector
        List<String> partitions = connector.getPartitions();
        log.info("Available partitions: {}", partitions);

        // Assign partitions to workers
        assignPartitions(partitions);

        // Start all workers
        for (ConsumerWorker worker : workers) {
            workerPool.submit(worker);
        }

        // Start batch writer
        workerPool.submit(batchWriter);

        // Start connector consumption (this manager acts as listener)
        try {
            connector.startConsuming(this);
        } catch (ConnectorException e) {
            log.error("Failed to start connector: {}", e.getMessage());
            running = false;
            throw new RuntimeException("Connector start failed", e);
        }

        log.info("Started {} workers for {} partitions", workerCount, partitions.size());
    }

    /**
     * Assign partitions to workers (round-robin).
     */
    private void assignPartitions(List<String> partitions) {
        int partitionCount = partitions.size();
        if (partitionCount == 0) {
            log.warn("No partitions available");
            return;
        }

        // Calculate partitions per worker
        int partitionsPerWorker = Math.max(1, partitionCount / workerCount);

        for (int i = 0; i < workerCount; i++) {
            int startIdx = i * partitionsPerWorker;
            int endIdx = (i == workerCount - 1) ? partitionCount : Math.min(startIdx + partitionsPerWorker, partitionCount);

            List<String> workerPartitions = new ArrayList<>(partitions.subList(startIdx, endIdx));

            // Create worker
            ConsumerWorker worker = new ConsumerWorker(
                i,
                workerPartitions,
                outputQueue,
                1000  // local queue size
            );
            workers.add(worker);
        }
    }

    /**
     * Stop parallel consumption.
     */
    public void stop() {
        running = false;

        // Stop connector
        connector.stopConsuming();

        // Stop all workers
        for (ConsumerWorker worker : workers) {
            worker.stop();
        }

        // Stop batch writer
        batchWriter.stop();

        // Shutdown thread pool
        workerPool.shutdown();
        try {
            workerPool.awaitTermination(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            workerPool.shutdownNow();
            Thread.currentThread().interrupt();
        }

        // Save final checkpoint
        Checkpoint finalCheckpoint = connector.getCurrentCheckpoint();
        if (finalCheckpoint != null) {
            try {
                checkpointManager.saveCheckpoint(finalCheckpoint);
            } catch (CheckpointException e) {
                log.error("Failed to save final checkpoint: {}", e.getMessage());
            }
        }

        // Close connector
        connector.close();

        log.info("Parallel consumer stopped");
    }

    /**
     * Check if manager is running.
     */
    public boolean isRunning() {
        return running;
    }

    // MessageListener implementation

    @Override
    public void onMessage(Message message) {
        if (!running) {
            return;
        }

        // Route message to appropriate worker based on partition
        String partitionId = message.getPartitionId();
        ConsumerWorker targetWorker = findWorkerForPartition(partitionId);

        if (targetWorker != null) {
            targetWorker.receiveMessage(message);
        } else {
            log.warn("No worker found for partition: {}", partitionId);
        }

        // Periodic checkpoint save
        Checkpoint checkpoint = message.toCheckpoint(connector.getSourceType(), connector.getSourceName());
        checkpointManager.periodicSave(checkpoint);
    }

    @Override
    public void onError(Exception error) {
        log.error("Error from connector: {}", error.getMessage());
        // In production, would delegate to ErrorHandler
    }

    /**
     * Find the worker responsible for a partition.
     */
    private ConsumerWorker findWorkerForPartition(String partitionId) {
        for (ConsumerWorker worker : workers) {
            if (worker.getAssignedPartitions().contains(partitionId)) {
                return worker;
            }
        }
        return null;
    }

    /**
     * Get statistics for all workers.
     */
    public List<WorkerStats> getWorkerStats() {
        List<WorkerStats> stats = new ArrayList<>();
        for (ConsumerWorker worker : workers) {
            stats.add(worker.getStats());
        }
        return stats;
    }

    /**
     * Get shared queue size.
     */
    public int getQueueSize() {
        return outputQueue.size();
    }

    /**
     * Get total events written.
     */
    public long getTotalWritten() {
        return batchWriter.getTotalWritten();
    }
}