package com.example.cdc.parser;

import lombok.Data;

import java.time.Instant;

/**
 * CloudEvents message model from CES.
 * Contains all CloudEvents standard attributes and CES extensions.
 */
@Data
public class CloudEventMessage {

    /**
     * CloudEvents spec version, fixed "1.0".
     */
    private String specversion;

    /**
     * Event type, format "com.microsoft.SQL.CES.DML.V{n}".
     */
    private String type;

    /**
     * Event source, currently fixed "/".
     */
    private String source;

    /**
     * Unique event ID (UUID).
     */
    private String id;

    /**
     * Logical ID for split message identification.
     * Same logical ID indicates segments of the same logical message.
     */
    private String logicalid;

    /**
     * Event timestamp (transaction commit time in UTC).
     */
    private Instant time;

    /**
     * Data content type, usually "application/json".
     */
    private String datacontenttype;

    /**
     * Operation type: INS, UPD, DEL.
     */
    private OperationType operation;

    /**
     * Segment index for split messages (0-based).
     */
    private int segmentindex;

    /**
     * Whether this is the final segment of a split message.
     */
    private boolean finalsegment;

    /**
     * Change event data (parsed from data field).
     */
    private ChangeEventData data;
}