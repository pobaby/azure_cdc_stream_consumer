package com.example.cdc.config;

import lombok.Data;

import java.util.List;

/**
 * Table capture configuration.
 */
@Data
public class TableCaptureConfig {

    /**
     * Table schema, default is dbo.
     */
    private String schema = "dbo";

    /**
     * Table name.
     */
    private String tableName;

    /**
     * List of columns to capture.
     * If empty or null, all columns will be captured.
     */
    private List<String> columns;
}