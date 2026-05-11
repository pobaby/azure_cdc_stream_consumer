package com.example.cdc.config;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for configuration model classes.
 */
class ConfigModelTest {

    @Test
    @DisplayName("CesStreamConfig should have all fields")
    void cesStreamConfigFields() {
        CesStreamConfig config = new CesStreamConfig();

        config.setSourceDatabase(new SourceDatabaseConfig());
        config.setMessageSystem(new MessageSystemConfig());
        config.setTables(List.of(new TableCaptureConfig()));
        config.setOutput(new OutputConfig());
        config.setParallelism(new ParallelismConfig());

        assertNotNull(config.getSourceDatabase());
        assertNotNull(config.getMessageSystem());
        assertNotNull(config.getTables());
        assertNotNull(config.getOutput());
        assertNotNull(config.getParallelism());
    }

    @Test
    @DisplayName("SourceDatabaseConfig should have default port")
    void sourceDatabaseConfigDefaultPort() {
        SourceDatabaseConfig config = new SourceDatabaseConfig();

        assertEquals(1433, config.getPort());
        assertEquals(AuthenticationType.SQL_AUTH, config.getAuthType());
    }

    @Test
    @DisplayName("ParallelismConfig should have default values")
    void parallelismConfigDefaults() {
        ParallelismConfig config = new ParallelismConfig();

        assertEquals(4, config.getWorkerCount());
        assertEquals(1000, config.getLocalQueueSize());
        assertEquals(5000, config.getSharedQueueSize());
        assertEquals(100, config.getBatchSize());
        assertEquals(Duration.ofSeconds(1), config.getBatchInterval());
    }

    @Test
    @DisplayName("OutputConfig should have default values")
    void outputConfigDefaults() {
        OutputConfig config = new OutputConfig();

        assertEquals(OutputType.FILE, config.getType());
        assertEquals("./output", config.getOutputPath());
        assertEquals("json", config.getFormat());
    }

    @Test
    @DisplayName("TableCaptureConfig should have default schema")
    void tableCaptureConfigDefaults() {
        TableCaptureConfig config = new TableCaptureConfig();

        assertEquals("dbo", config.getSchema());
    }
}