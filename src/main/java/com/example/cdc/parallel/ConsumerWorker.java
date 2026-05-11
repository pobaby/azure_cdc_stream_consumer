package com.example.cdc.parallel;

import com.example.cdc.connector.Message;
import com.example.cdc.faulttolerance.Checkpoint;
import com.example.cdc.parser.ChangeEvent;
import com.example.cdc.parser.CloudEventParser;
import com.example.cdc.parser.ParseException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Consumer worker that processes messages from assigned partitions.
 * Each worker has its own local queue for buffering messages before processing.
 */
public class ConsumerWorker implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(ConsumerWorker.class);
    private static final int DEFAULT_LOCAL_QUEUE_SIZE = 1000;

    private final int workerId;
    private final List<String> assignedPartitions;
    private final SharedOutputQueue outputQueue;
    private final CloudEventParser parser;

    private volatile boolean running = true;
    private final BlockingQueue<Message> localQueue;
    private final AtomicLong processedCount = new AtomicLong(0);
    private final AtomicLong lastSequenceNumber = new AtomicLong(-1);

    public ConsumerWorker(int workerId, List<String> assignedPartitions,
                          SharedOutputQueue outputQueue, int localQueueSize) {
        this.workerId = workerId;
        this.assignedPartitions = assignedPartitions;
        this.outputQueue = outputQueue;
        this.parser = new CloudEventParser();
        this.localQueue = new LinkedBlockingQueue<>(localQueueSize > 0 ? localQueueSize : DEFAULT_LOCAL_QUEUE_SIZE);
    }

    @Override
    public void run() {
        log.info("Worker {} started for partitions: {}", workerId, assignedPartitions);

        while (running) {
            try {
                // Poll for message from local queue
                Message message = localQueue.poll(100, TimeUnit.MILLISECONDS);
                if (message == null) {
                    continue;
                }

                // Parse message
                try {
                    ChangeEvent event = processMessage(message);
                    if (event != null) {
                        // Put into shared output queue
                        outputQueue.put(event);
                        processedCount.incrementAndGet();
                        lastSequenceNumber.set(message.getSequenceNumber());
                    }
                } catch (ParseException e) {
                    log.error("Worker {} failed to parse message: {}", workerId, e.getMessage());
                    // Note: Error handling would be delegated to ErrorHandler in production
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.info("Worker {} interrupted", workerId);
                break;
            }
        }

        log.info("Worker {} stopped. Processed {} messages", workerId, processedCount.get());
    }

    /**
     * Process a raw message into a ChangeEvent.
     */
    private ChangeEvent processMessage(Message message) throws ParseException {
        try {
            com.example.cdc.parser.CloudEventMessage cloudEvent = parser.parse(message.getRawContent());
            if (cloudEvent == null) {
                // Split message not yet complete
                return null;
            }
            return parser.convertToChangeEvent(cloudEvent);
        } catch (ParseException e) {
            throw e;
        }
    }

    /**
     * Receive a message from the connector.
     * Called by the connector when a new message arrives.
     *
     * @param message the message to receive
     */
    public void receiveMessage(Message message) {
        try {
            localQueue.put(message);
        } catch (InterruptedException e) {
            log.warn("Worker {} interrupted while receiving message", workerId);
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Stop the worker.
     */
    public void stop() {
        running = false;
    }

    /**
     * Check if worker is running.
     *
     * @return true if worker is active
     */
    public boolean isRunning() {
        return running;
    }

    /**
     * Get worker statistics.
     *
     * @return current worker stats
     */
    public WorkerStats getStats() {
        return new WorkerStats(
            workerId,
            assignedPartitions,
            localQueue.size(),
            lastSequenceNumber.get(),
            processedCount.get()
        );
    }

    /**
     * Get worker ID.
     */
    public int getWorkerId() {
        return workerId;
    }

    /**
     * Get assigned partitions.
     */
    public List<String> getAssignedPartitions() {
        return assignedPartitions;
    }

    /**
     * Get local queue size.
     */
    public int getLocalQueueSize() {
        return localQueue.size();
    }
}