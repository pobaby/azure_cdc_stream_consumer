package com.example.cdc.parser;

import lombok.Data;

import java.util.Map;

/**
 * Event row data containing before and after values.
 * In CES CloudEvents, old and current are JSON strings that need secondary parsing.
 */
@Data
public class EventRow {

    /**
     * Before values (old state).
     * Empty {} for INSERT operations.
     * Contains row data before UPDATE/DELETE.
     */
    private Map<String, Object> old;

    /**
     * After values (current state).
     * Empty {} for DELETE operations.
     * Contains row data after INSERT/UPDATE.
     */
    private Map<String, Object> current;
}