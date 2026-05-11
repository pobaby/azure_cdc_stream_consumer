package com.example.cdc.parser;

/**
 * Operation type enum for CDC events.
 * Maps to CES CloudEvents operation field: INS, UPD, DEL.
 */
public enum OperationType {

    /**
     * Insert operation.
     */
    INS("INS", "INSERT"),

    /**
     * Update operation.
     */
    UPD("UPD", "UPDATE"),

    /**
     * Delete operation.
     */
    DEL("DEL", "DELETE");

    private final String cesValue;
    private final String displayValue;

    OperationType(String cesValue, String displayValue) {
        this.cesValue = cesValue;
        this.displayValue = displayValue;
    }

    /**
     * Get the CES CloudEvents operation value.
     *
     * @return CES value (INS/UPD/DEL)
     */
    public String getCesValue() {
        return cesValue;
    }

    /**
     * Get the human-readable display value.
     *
     * @return display value (INSERT/UPDATE/DELETE)
     */
    public String getDisplayValue() {
        return displayValue;
    }

    /**
     * Parse operation type from CES CloudEvents value.
     *
     * @param value CES operation value (INS/UPD/DEL)
     * @return corresponding OperationType
     */
    public static OperationType fromCesValue(String value) {
        for (OperationType type : values()) {
            if (type.cesValue.equalsIgnoreCase(value)) {
                return type;
            }
        }
        throw new IllegalArgumentException("Unknown operation type: " + value);
    }
}