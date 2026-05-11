package com.example.cdc.parser;

import lombok.Data;

/**
 * Transaction information from CES CloudEvents.
 */
@Data
public class TransactionInfo {

    /**
     * Commit LSN (Log Sequence Number).
     */
    private String commitlsn;

    /**
     * Begin LSN.
     */
    private String beginlsn;

    /**
     * Sequence number within transaction.
     */
    private int sequencenumber;

    /**
     * Commit time in ISO 8601 format.
     */
    private String committime;
}