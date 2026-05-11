package com.example.cdc.parser;

import lombok.Data;

import java.time.Instant;
import java.util.Map;

/**
 * Simplified change event model for output.
 * This is the unified format after parsing CES CloudEvents.
 */
@Data
public class ChangeEvent {

    /**
     * Unique event ID (from CloudEvents id field).
     */
    private String eventId;

    /**
     * Event timestamp (from CloudEvents time field, transaction commit time).
     */
    private Instant eventTime;

    /**
     * Operation type (INSERT, UPDATE, DELETE).
     */
    private OperationType operation;

    /**
     * Source database name.
     */
    private String database;

    /**
     * Source schema name.
     */
    private String schema;

    /**
     * Source table name.
     */
    private String tableName;

    /**
     * Primary key values as a map.
     */
    private Map<String, Object> primaryKey;

    /**
     * Row data after the change (for INSERT/UPDATE).
     * Null for DELETE operations.
     */
    private Map<String, Object> data;

    /**
     * Row data before the change (for UPDATE/DELETE).
     * Null for INSERT operations.
     */
    private Map<String, Object> oldData;

    /**
     * Transaction commit LSN.
     */
    private String commitLsn;

    /**
     * Transaction commit time.
     */
    private Instant commitTime;

    /**
     * Column metadata (optional, may be removed for simplification).
     */
    private Map<String, ColumnMetaData> columns;
}