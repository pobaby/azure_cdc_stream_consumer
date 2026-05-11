package com.example.cdc.parallel;

import com.example.cdc.config.OutputConfig;
import com.example.cdc.output.FileOutputHandler;
import com.example.cdc.output.OutputHandler;
import com.example.cdc.output.OutputException;
import com.example.cdc.parser.ChangeEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Batch output writer that drains events from shared queue and writes them in batches.
 * Runs in a separate thread for efficient async writing.
 */
public class BatchOutputWriter implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(BatchOutputWriter.class);

    private final SharedOutputQueue inputQueue;
    private final OutputHandler outputHandler;
    private final int batchSize;
    private final Duration batchInterval;

    private volatile boolean running = true;
    private final List<ChangeEvent> batchBuffer;
    private Instant lastWriteTime;
    private long totalWritten = 0;

    public BatchOutputWriter(SharedOutputQueue inputQueue, OutputConfig config,
                             int batchSize, Duration batchInterval) {
        this.inputQueue = inputQueue;
        this.outputHandler = new FileOutputHandler();
        this.batchSize = batchSize;
        this.batchInterval = batchInterval;
        this.batchBuffer = new ArrayList<>(batchSize);
        this.lastWriteTime = Instant.now();

        // Initialize output handler
        try {
            outputHandler.initialize(config);
        } catch (OutputException e) {
            log.error("Failed to initialize output handler: {}", e.getMessage());
            throw new RuntimeException("Output handler initialization failed", e);
        }
    }

    @Override
    public void run() {
        log.info("Batch output writer started (batchSize={}, interval={})", batchSize, batchInterval);

        while (running) {
            try {
                // Poll for events
                ChangeEvent event = inputQueue.poll(50);
                if (event != null) {
                    batchBuffer.add(event);
                }

                // Check if we should write
                boolean shouldWrite = batchBuffer.size() >= batchSize ||
                    Instant.now().isAfter(lastWriteTime.plus(batchInterval));

                if (shouldWrite && !batchBuffer.isEmpty()) {
                    writeBatch();
                    lastWriteTime = Instant.now();
                }

            } catch (InterruptedException e) {
                // Final write before exiting
                if (!batchBuffer.isEmpty()) {
                    writeBatch();
                }
                Thread.currentThread().interrupt();
                break;
            }
        }

        // Final cleanup
        try {
            outputHandler.close();
        } catch (Exception e) {
            log.warn("Error closing output handler: {}", e.getMessage());
        }

        log.info("Batch output writer stopped. Total written: {}", totalWritten);
    }

    /**
     * Write the current batch to output.
     */
    private void writeBatch() {
        if (batchBuffer.isEmpty()) {
            return;
        }

        try {
            List<ChangeEvent> batchToWrite = new ArrayList<>(batchBuffer);
            outputHandler.outputBatch(batchToWrite);
            totalWritten += batchToWrite.size();
            batchBuffer.clear();
            log.debug("Written batch of {} events", batchToWrite.size());

        } catch (OutputException e) {
            log.error("Failed to write batch: {}", e.getMessage());
            // In production, would trigger error handler
            // For now, keep events in buffer for retry
        }
    }

    /**
     * Stop the writer.
     */
    public void stop() {
        running = false;
    }

    /**
     * Check if writer is running.
     */
    public boolean isRunning() {
        return running;
    }

    /**
     * Get total events written.
     */
    public long getTotalWritten() {
        return totalWritten;
    }

    /**
     * Get current buffer size.
     */
    public int getBufferSize() {
        return batchBuffer.size();
    }
}