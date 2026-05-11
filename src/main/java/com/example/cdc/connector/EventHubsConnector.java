package com.example.cdc.connector;

import com.azure.core.util.IterableStream;
import com.azure.identity.DefaultAzureCredentialBuilder;
import com.azure.messaging.eventhubs.EventHubConsumerClient;
import com.azure.messaging.eventhubs.EventHubClientBuilder;
import com.azure.messaging.eventhubs.models.EventPosition;
import com.azure.messaging.eventhubs.models.PartitionEvent;
import com.example.cdc.config.AuthenticationType;
import com.example.cdc.config.MessageSystemConfig;
import com.example.cdc.faulttolerance.Checkpoint;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Event Hubs connector implementation using Azure SDK.
 * Consumes change events from Azure Event Hubs.
 */
public class EventHubsConnector implements SourceConnector {

    private static final Logger log = LoggerFactory.getLogger(EventHubsConnector.class);
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    private MessageSystemConfig config;
    private EventHubConsumerClient consumerClient;
    private volatile boolean running = false;
    private final AtomicReference<Checkpoint> currentCheckpoint = new AtomicReference<>();
    private final AtomicBoolean consumingStarted = new AtomicBoolean(false);
    private List<String> partitionIds;

    @Override
    public void initialize(MessageSystemConfig config) throws ConnectorException {
        this.config = config;
        try {
            EventHubClientBuilder builder = new EventHubClientBuilder()
                .fullyQualifiedNamespace(config.getNamespace())
                .eventHubName(config.getEventHubName())
                .consumerGroup(config.getConsumerGroup() != null ? config.getConsumerGroup() : "$Default");

            // Configure authentication
            if (config.getAuth() != null && config.getAuth().getType() == AuthenticationType.MANAGED_IDENTITY) {
                builder.credential(new DefaultAzureCredentialBuilder().build());
            } else if (config.getAuth() != null && config.getAuth().getType() == AuthenticationType.CONNECTION_STRING) {
                builder.connectionString(config.getAuth().getConnectionString());
            } else {
                throw new ConnectorException("Unsupported authentication type for Event Hubs");
            }

            this.consumerClient = builder.buildConsumerClient();

            // Convert IterableStream to List
            IterableStream<String> partitionStream = consumerClient.getPartitionIds();
            this.partitionIds = new ArrayList<>();
            for (String partitionId : partitionStream) {
                partitionIds.add(partitionId);
            }

            log.info("Event Hubs connector initialized: {} partitions", partitionIds.size());

        } catch (Exception e) {
            throw new ConnectorException("Failed to initialize Event Hubs connector: " + e.getMessage(), e);
        }
    }

    @Override
    public void startConsuming(MessageListener listener) throws ConnectorException {
        if (consumerClient == null) {
            throw new ConnectorException("Connector not initialized");
        }

        running = true;
        consumingStarted.set(true);

        // Start from earliest or from saved checkpoint
        EventPosition startPosition = EventPosition.earliest();
        Checkpoint savedCheckpoint = currentCheckpoint.get();
        if (savedCheckpoint != null && savedCheckpoint.isValid()) {
            startPosition = EventPosition.fromSequenceNumber(savedCheckpoint.getSequenceNumber());
            log.info("Resuming from checkpoint: {}", savedCheckpoint);
        }

        // Subscribe to all partitions
        for (String partitionId : partitionIds) {
            subscribeToPartition(partitionId, startPosition, listener);
        }

        log.info("Started consuming from {} partitions", partitionIds.size());
    }

    /**
     * Subscribe to a single partition.
     */
    private void subscribeToPartition(String partitionId, EventPosition position, MessageListener listener) {
        // Start a thread to receive events from this partition
        new Thread(() -> {
            try {
                IterableStream<PartitionEvent> events = consumerClient.receiveFromPartition(
                    partitionId,
                    100,  // maximum events per batch
                    position,
                    Duration.ofSeconds(60)
                );

                for (PartitionEvent partitionEvent : events) {
                    if (!running) {
                        break;
                    }

                    try {
                        // Get event data from PartitionEvent
                        String content = partitionEvent.getData().getBodyAsString();
                        // Get sequence number and enqueued time from the event properties
                        long sequenceNumber = partitionEvent.getData().getSequenceNumber();
                        Instant enqueuedTime = partitionEvent.getData().getEnqueuedTime();
                        String partitionKey = partitionEvent.getData().getPartitionKey();

                        Message message = new Message(
                            content,
                            partitionId,
                            sequenceNumber,
                            enqueuedTime,
                            partitionKey
                        );

                        listener.onMessage(message);

                        // Update checkpoint
                        currentCheckpoint.set(message.toCheckpoint("EVENT_HUBS", config.getEventHubName()));

                    } catch (Exception e) {
                        log.error("Error processing event from partition {}: {}", partitionId, e.getMessage());
                        listener.onError(e);
                    }
                }
            } catch (Exception e) {
                log.error("Error receiving from partition {}: {}", partitionId, e.getMessage());
                listener.onError(e);
            }
        }, "partition-" + partitionId).start();
    }

    @Override
    public void stopConsuming() {
        running = false;
        log.info("Stopped consuming from Event Hubs");
    }

    @Override
    public Checkpoint getCurrentCheckpoint() {
        return currentCheckpoint.get();
    }

    @Override
    public void seekToCheckpoint(Checkpoint checkpoint) throws ConnectorException {
        if (checkpoint == null || !checkpoint.isValid()) {
            throw new ConnectorException("Invalid checkpoint");
        }

        currentCheckpoint.set(checkpoint);
        log.info("Seeking to checkpoint: {}", checkpoint);
        // The actual seek happens when startConsuming is called with this checkpoint
    }

    @Override
    public void commitCheckpoint(Checkpoint checkpoint) {
        currentCheckpoint.set(checkpoint);
        log.debug("Checkpoint committed: {}", checkpoint);
        // Event Hubs consumer client doesn't have explicit commit - checkpoint is managed externally
    }

    @Override
    public List<String> getPartitions() {
        return partitionIds != null ? partitionIds : new ArrayList<>();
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
        if (consumerClient != null) {
            try {
                consumerClient.close();
                log.info("Event Hubs connector closed");
            } catch (Exception e) {
                log.warn("Error closing Event Hubs client: {}", e.getMessage());
            }
        }
    }
}