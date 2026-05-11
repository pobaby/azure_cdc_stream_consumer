package com.example.cdc.config;

/**
 * Message system type enum.
 */
public enum MessageSystemType {

    /**
     * Azure Event Hubs.
     */
    EVENT_HUBS("EVENT_HUBS"),

    /**
     * Self-hosted Kafka.
     */
    KAFKA("KAFKA");

    private final String value;

    MessageSystemType(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    public static MessageSystemType fromValue(String value) {
        for (MessageSystemType type : values()) {
            if (type.value.equalsIgnoreCase(value)) {
                return type;
            }
        }
        throw new IllegalArgumentException("Unknown message system type: " + value);
    }
}