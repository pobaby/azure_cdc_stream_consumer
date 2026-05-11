package com.example.cdc.config;

/**
 * Output type enum.
 */
public enum OutputType {

    /**
     * Output to file.
     */
    FILE("FILE"),

    /**
     * Output to queue (future extension).
     */
    QUEUE("QUEUE"),

    /**
     * Output to log (for debugging).
     */
    LOG("LOG");

    private final String value;

    OutputType(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    public static OutputType fromValue(String value) {
        for (OutputType type : values()) {
            if (type.value.equalsIgnoreCase(value)) {
                return type;
            }
        }
        throw new IllegalArgumentException("Unknown output type: " + value);
    }
}