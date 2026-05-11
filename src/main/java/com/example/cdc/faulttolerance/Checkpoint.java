package com.example.cdc.faulttolerance;

import lombok.Data;

import java.time.Instant;

/**
 * Represents a checkpoint in the consumption process.
 * Used for resume-from-breakpoint functionality.
 */
@Data
public class Checkpoint {

    /**
     * Source type: EVENT_HUBS or KAFKA.
     */
    private String sourceType;

    /**
     * Source name: Event Hub name or Kafka topic.
     */
    private String sourceName;

    /**
     * Partition ID.
     */
    private String partitionId;

    /**
     * Sequence number (Event Hubs) or offset (Kafka).
     */
    private long sequenceNumber;

    /**
     * Time when message was enqueued.
     */
    private Instant enqueuedTime;

    /**
     * Time when checkpoint was saved.
     */
    private Instant savedTime;

    public Checkpoint() {
        // Default constructor for deserialization
    }

    public Checkpoint(String sourceType, String sourceName, String partitionId,
                      long sequenceNumber, Instant enqueuedTime, Instant savedTime) {
        this.sourceType = sourceType;
        this.sourceName = sourceName;
        this.partitionId = partitionId;
        this.sequenceNumber = sequenceNumber;
        this.enqueuedTime = enqueuedTime;
        this.savedTime = savedTime;
    }

    /**
     * Check if this checkpoint is valid for resuming.
     */
    public boolean isValid() {
        return sourceType != null && !sourceType.isEmpty()
            && sourceName != null && !sourceName.isEmpty()
            && partitionId != null && !partitionId.isEmpty()
            && sequenceNumber >= 0;
    }

    /**
     * Create a copy with updated saved time.
     */
    public Checkpoint withSavedTime(Instant savedTime) {
        return new Checkpoint(
            sourceType, sourceName, partitionId,
            sequenceNumber, enqueuedTime, savedTime
        );
    }
}