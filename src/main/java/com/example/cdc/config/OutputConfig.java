package com.example.cdc.config;

import lombok.Data;

/**
 * Output configuration.
 */
@Data
public class OutputConfig {

    /**
     * Output type: FILE, QUEUE, or LOG.
     */
    private OutputType type = OutputType.FILE;

    /**
     * Output file path (for FILE type).
     */
    private String outputPath = "./output";

    /**
     * Output format: json or avro.
     */
    private String format = "json";

    /**
     * Queue path (for QUEUE type, future extension).
     */
    private String queuePath;
}