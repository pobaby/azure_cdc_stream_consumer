package com.example.cdc.connector;

import com.example.cdc.faulttolerance.Checkpoint;

import java.time.Instant;

/**
 * Represents a message received from Event Hubs or Kafka.
 */
public class Message {

    private final String rawContent;
    private final String partitionId;
    private final long sequenceNumber;
    private final Instant enqueuedTime;
    private final String partitionKey;

    public Message(String rawContent, String partitionId, long sequenceNumber, Instant enqueuedTime) {
        this(rawContent, partitionId, sequenceNumber, enqueuedTime, null);
    }

    public Message(String rawContent, String partitionId, long sequenceNumber,
                   Instant enqueuedTime, String partitionKey) {
        this.rawContent = rawContent;
        this.partitionId = partitionId;
        this.sequenceNumber = sequenceNumber;
        this.enqueuedTime = enqueuedTime;
        this.partitionKey = partitionKey;
    }

    public String getRawContent() {
        return rawContent;
    }

    public String getPartitionId() {
        return partitionId;
    }

    public long getSequenceNumber() {
        return sequenceNumber;
    }

    public Instant getEnqueuedTime() {
        return enqueuedTime;
    }

    public String getPartitionKey() {
        return partitionKey;
    }

    /**
     * Convert to checkpoint for persistence.
     */
    public Checkpoint toCheckpoint(String sourceType, String sourceName) {
        return new Checkpoint(
            sourceType,
            sourceName,
            partitionId,
            sequenceNumber,
            enqueuedTime,
            Instant.now()
        );
    }
}