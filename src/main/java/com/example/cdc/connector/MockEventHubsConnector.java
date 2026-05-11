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
 * Mock Event Hubs connector for testing.
 * In production, this would use azure-messaging-eventhubs SDK.
 */
public class MockEventHubsConnector implements SourceConnector {

    private static final Logger log = LoggerFactory.getLogger(MockEventHubsConnector.class);

    private MessageSystemConfig config;
    private volatile boolean running = false;
    private MessageListener listener;
    private final AtomicReference<Checkpoint> currentCheckpoint = new AtomicReference<>();
    private final List<String> mockMessages = new ArrayList<>();
    private int messageIndex = 0;

    @Override
    public void initialize(MessageSystemConfig config) throws ConnectorException {
        this.config = config;
        log.info("Mock Event Hubs connector initialized for: {}", config.getEventHubName());
    }

    @Override
    public void startConsuming(MessageListener listener) throws ConnectorException {
        this.listener = listener;
        this.running = true;
        log.info("Mock Event Hubs connector started consuming");

        // Simulate message delivery in background thread
        new Thread(() -> {
            while (running && messageIndex < mockMessages.size()) {
                try {
                    String msg = mockMessages.get(messageIndex);
                    Message message = new Message(
                        msg,
                        "partition-0",
                        messageIndex,
                        Instant.now()
                    );
                    listener.onMessage(message);
                    currentCheckpoint.set(message.toCheckpoint("EVENT_HUBS", config.getEventHubName()));
                    messageIndex++;
                    Thread.sleep(100);  // Simulate message arrival rate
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
        log.info("Mock Event Hubs connector stopped");
    }

    @Override
    public Checkpoint getCurrentCheckpoint() {
        return currentCheckpoint.get();
    }

    @Override
    public void seekToCheckpoint(Checkpoint checkpoint) throws ConnectorException {
        if (checkpoint != null) {
            messageIndex = (int) checkpoint.getSequenceNumber();
            log.info("Seeking to checkpoint: sequence {}", messageIndex);
        }
    }

    @Override
    public void commitCheckpoint(Checkpoint checkpoint) {
        currentCheckpoint.set(checkpoint);
        log.debug("Checkpoint committed: {}", checkpoint);
    }

    @Override
    public List<String> getPartitions() {
        return Collections.singletonList("partition-0");
    }

    @Override
    public String getSourceType() {
        return "EVENT_HUBS";
    }

    @Override
    public String getSourceName() {
        return config != null ? config.getEventHubName() : "unknown";
    }

    @Override
    public void close() {
        stopConsuming();
        mockMessages.clear();
        log.info("Mock Event Hubs connector closed");
    }

    /**
     * Add mock messages for testing.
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