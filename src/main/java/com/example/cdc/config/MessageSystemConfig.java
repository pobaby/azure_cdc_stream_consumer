package com.example.cdc.config;

import lombok.Data;

/**
 * Message system configuration for Event Hubs or Kafka.
 */
@Data
public class MessageSystemConfig {

    /**
     * Message system type: EVENT_HUBS or KAFKA.
     */
    private MessageSystemType type;

    /**
     * For Event Hubs: namespace (e.g., your-namespace.servicebus.windows.net).
     * For Kafka: bootstrap servers (e.g., localhost:9092).
     */
    private String namespace;

    /**
     * Event Hub name (only for Event Hubs).
     */
    private String eventHubName;

    /**
     * Kafka topic name (only for Kafka).
     */
    private String topic;

    /**
     * Consumer group name.
     */
    private String consumerGroup;

    /**
     * Authentication configuration.
     */
    private AuthenticationConfig auth;

    /**
     * Number of partitions (optional, for parallel consumption).
     */
    private int partitions = 1;
}