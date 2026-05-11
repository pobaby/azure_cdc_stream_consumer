package com.example.cdc.parser;

import lombok.Data;

import java.util.List;

/**
 * Event source metadata from CES CloudEvents data.eventsource.
 */
@Data
public class EventSource {

    /**
     * Database name.
     */
    private String db;

    /**
     * Schema name (default dbo).
     */
    private String schema;

    /**
     * Table name.
     */
    private String tbl;

    /**
     * Column metadata list.
     */
    private List<ColumnInfo> cols;

    /**
     * Primary key information list.
     */
    private List<PrimaryKeyInfo> pkkey;

    /**
     * Transaction information.
     */
    private TransactionInfo transaction;
}