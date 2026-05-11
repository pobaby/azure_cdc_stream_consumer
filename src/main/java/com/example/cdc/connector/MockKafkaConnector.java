package com.example.cdc.connector;

import com.example.cdc.config.AuthenticationType;
import com.example.cdc.config.MessageSystemConfig;
import com.example.cdc.faulttolerance.Checkpoint;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Mock Kafka connector for testing.
 * In production, this would use kafka-clients SDK.
 */
public class MockKafkaConnector implements SourceConnector {

    private static final Logger log = LoggerFactory.getLogger(MockKafkaConnector.class);

    private MessageSystemConfig config;
    private volatile boolean running = false;
    private MessageListener listener;
    private final AtomicReference<Checkpoint> currentCheckpoint = new AtomicReference<>();
    private final List<String> mockMessages = new ArrayList<>();
    private long currentOffset = 0;

    @Override
    public void initialize(MessageSystemConfig config) throws ConnectorException {
        this.config = config;
        log.info("Mock Kafka connector initialized for topic: {}", config.getTopic());
    }

    @Override
    public void startConsuming(MessageListener listener) throws ConnectorException {
        this.listener = listener;
        this.running = true;
        log.info("Mock Kafka connector started consuming");

        // Simulate message delivery
        new Thread(() -> {
            while (running && currentOffset < mockMessages.size()) {
                try {
                    String msg = mockMessages.get((int) currentOffset);
                    Message message = new Message(
                        msg,
                        "0",  // Kafka partition as string
                        currentOffset,
                        Instant.now()
                    );
                    listener.onMessage(message);
                    currentCheckpoint.set(message.toCheckpoint("KAFKA", config.getTopic()));
                    currentOffset++;
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }).start();
    }

    @Override
    public void stopConsuming() {
        running = false;
        log.info("Mock Kafka connector stopped");
    }

    @Override
    public Checkpoint getCurrentCheckpoint() {
        return currentCheckpoint.get();
    }

    @Override
    public void seekToCheckpoint(Checkpoint checkpoint) throws ConnectorException {
        if (checkpoint != null) {
            currentOffset = checkpoint.getSequenceNumber();
            log.info("Seeking to offset: {}", currentOffset);
        }
    }

    @Override
    public void commitCheckpoint(Checkpoint checkpoint) {
        currentCheckpoint.set(checkpoint);
        log.debug("Offset committed: {}", checkpoint);
    }

    @Override
    public List<String> getPartitions() {
        return Collections.singletonList("0");
    }

    @Override
    public String getSourceType() {
        return "KAFKA";
    }

    @Override
    public String getSourceName() {
        return config != null ? config.getTopic() : "unknown";
    }

    @Override
    public void close() {
        stopConsuming();
        mockMessages.clear();
        log.info("Mock Kafka connector closed");
    }

    /**
     * Add mock message for testing.
     */
    public void addMockMessage(String message) {
        mockMessages.add(message);
    }

    /**
     * Get the listener for testing.
     */
    public MessageListener getListener() {
        return listener;
    }

    /**
     * Check if connector is running.
     */
    public boolean isRunning() {
        return running;
    }
}