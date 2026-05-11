package com.example.cdc.parser;

import lombok.Data;

/**
 * Change event data from CES CloudEvents data field.
 */
@Data
public class ChangeEventData {

    /**
     * Event source metadata (database, schema, table, columns, etc.).
     */
    private EventSource eventsource;

    /**
     * Row data (old and current values).
     */
    private EventRow eventrow;

    /**
     * Raw data string for split message assembly.
     * Used when message is split into multiple segments.
     */
    private String rawDataString;
}