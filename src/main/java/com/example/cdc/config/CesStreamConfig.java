package com.example.cdc.config;

import lombok.Data;

import java.util.List;

/**
 * Main configuration class for CDC Stream Consumer.
 * Contains all configuration sections needed for the consumer to operate.
 */
@Data
public class CesStreamConfig {

    /**
     * Source database configuration (Azure SQL / SQL Server).
     */
    private SourceDatabaseConfig sourceDatabase;

    /**
     * Message system configuration (Event Hubs / Kafka).
     */
    private MessageSystemConfig messageSystem;

    /**
     * List of tables to capture changes from.
     */
    private List<TableCaptureConfig> tables;

    /**
     * Output configuration (file path, format, etc.).
     */
    private OutputConfig output;

    /**
     * Parallelism configuration for high throughput.
     */
    private ParallelismConfig parallelism;
}