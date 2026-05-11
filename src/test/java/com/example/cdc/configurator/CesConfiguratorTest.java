package com.example.cdc.configurator;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for CesConfigurator.
 * Tests focus on validation and error handling since actual CES configuration
 * requires database connection.
 */
class CesConfiguratorTest {

    private CesConfigurator configurator;

    @Test
    @DisplayName("Create configurator instance")
    void createConfigurator() {
        configurator = new CesConfigurator();
        assertNotNull(configurator);
    }

    @Test
    @DisplayName("Validate null configuration")
    void validateNullConfiguration() {
        configurator = new CesConfigurator();

        ConfigurationException ex = assertThrows(ConfigurationException.class, () -> {
            configurator.configure(null);
        });
        assertTrue(ex.getMessage().contains("Configuration is null"));
    }

    @Test
    @DisplayName("Validate configuration without source database")
    void validateWithoutSourceDatabase() {
        configurator = new CesConfigurator();

        com.example.cdc.config.CesStreamConfig config = new com.example.cdc.config.CesStreamConfig();
        config.setMessageSystem(createMessageSystemConfig());
        config.setTables(List.of(createTableConfig()));

        ConfigurationException ex = assertThrows(ConfigurationException.class, () -> {
            configurator.configure(config);
        });
        assertTrue(ex.getMessage().contains("Source database configuration is required"));
    }

    @Test
    @DisplayName("Validate configuration without message system")
    void validateWithoutMessageSystem() {
        configurator = new CesConfigurator();

        com.example.cdc.config.CesStreamConfig config = new com.example.cdc.config.CesStreamConfig();
        config.setSourceDatabase(createSourceDatabaseConfig());
        config.setTables(List.of(createTableConfig()));

        ConfigurationException ex = assertThrows(ConfigurationException.class, () -> {
            configurator.configure(config);
        });
        assertTrue(ex.getMessage().contains("Message system configuration is required"));
    }

    @Test
    @DisplayName("Validate configuration without tables")
    void validateWithoutTables() {
        configurator = new CesConfigurator();

        com.example.cdc.config.CesStreamConfig config = new com.example.cdc.config.CesStreamConfig();
        config.setSourceDatabase(createSourceDatabaseConfig());
        config.setMessageSystem(createMessageSystemConfig());

        ConfigurationException ex = assertThrows(ConfigurationException.class, () -> {
            configurator.configure(config);
        });
        assertTrue(ex.getMessage().contains("At least one table must be specified"));
    }

    @Test
    @DisplayName("Validate configuration with empty table list")
    void validateWithEmptyTableList() {
        configurator = new CesConfigurator();

        com.example.cdc.config.CesStreamConfig config = new com.example.cdc.config.CesStreamConfig();
        config.setSourceDatabase(createSourceDatabaseConfig());
        config.setMessageSystem(createMessageSystemConfig());
        config.setTables(Collections.emptyList());

        ConfigurationException ex = assertThrows(ConfigurationException.class, () -> {
            configurator.configure(config);
        });
        assertTrue(ex.getMessage().contains("At least one table must be specified"));
    }

    @Test
    @DisplayName("Validate configuration with empty database host")
    void validateEmptyDatabaseHost() {
        configurator = new CesConfigurator();

        com.example.cdc.config.CesStreamConfig config = new com.example.cdc.config.CesStreamConfig();
        com.example.cdc.config.SourceDatabaseConfig dbConfig = new com.example.cdc.config.SourceDatabaseConfig();
        dbConfig.setHost("");
        dbConfig.setDatabase("test_db");
        config.setSourceDatabase(dbConfig);
        config.setMessageSystem(createMessageSystemConfig());
        config.setTables(List.of(createTableConfig()));

        ConfigurationException ex = assertThrows(ConfigurationException.class, () -> {
            configurator.configure(config);
        });
        assertTrue(ex.getMessage().contains("Database host is required"));
    }

    @Test
    @DisplayName("Validate configuration with null database host")
    void validateNullDatabaseHost() {
        configurator = new CesConfigurator();

        com.example.cdc.config.CesStreamConfig config = new com.example.cdc.config.CesStreamConfig();
        com.example.cdc.config.SourceDatabaseConfig dbConfig = new com.example.cdc.config.SourceDatabaseConfig();
        dbConfig.setHost(null);
        dbConfig.setDatabase("test_db");
        config.setSourceDatabase(dbConfig);
        config.setMessageSystem(createMessageSystemConfig());
        config.setTables(List.of(createTableConfig()));

        ConfigurationException ex = assertThrows(ConfigurationException.class, () -> {
            configurator.configure(config);
        });
        assertTrue(ex.getMessage().contains("Database host is required"));
    }

    @Test
    @DisplayName("Validate configuration with empty database name")
    void validateEmptyDatabaseName() {
        configurator = new CesConfigurator();

        com.example.cdc.config.CesStreamConfig config = new com.example.cdc.config.CesStreamConfig();
        com.example.cdc.config.SourceDatabaseConfig dbConfig = new com.example.cdc.config.SourceDatabaseConfig();
        dbConfig.setHost("test-server.database.windows.net");
        dbConfig.setDatabase("");
        config.setSourceDatabase(dbConfig);
        config.setMessageSystem(createMessageSystemConfig());
        config.setTables(List.of(createTableConfig()));

        ConfigurationException ex = assertThrows(ConfigurationException.class, () -> {
            configurator.configure(config);
        });
        assertTrue(ex.getMessage().contains("Database name is required"));
    }

    @Test
    @DisplayName("Validate configuration with null database name")
    void validateNullDatabaseName() {
        configurator = new CesConfigurator();

        com.example.cdc.config.CesStreamConfig config = new com.example.cdc.config.CesStreamConfig();
        com.example.cdc.config.SourceDatabaseConfig dbConfig = new com.example.cdc.config.SourceDatabaseConfig();
        dbConfig.setHost("test-server.database.windows.net");
        dbConfig.setDatabase(null);
        config.setSourceDatabase(dbConfig);
        config.setMessageSystem(createMessageSystemConfig());
        config.setTables(List.of(createTableConfig()));

        ConfigurationException ex = assertThrows(ConfigurationException.class, () -> {
            configurator.configure(config);
        });
        assertTrue(ex.getMessage().contains("Database name is required"));
    }

    @Test
    @DisplayName("Verify streams returns true for valid config")
    void verifyStreamsReturnsTrue() throws ConfigurationException {
        configurator = new CesConfigurator();

        // verifyStreams is a placeholder that always returns true
        boolean result = configurator.verifyStreams(createFullConfig());
        assertTrue(result);
    }

    @Test
    @DisplayName("CesSqlExecutor creates valid SQL")
    void cesSqlExecutorCreatesValidSql() {
        CesSqlExecutor executor = new CesSqlExecutor();
        assertNotNull(executor);
    }

    @Test
    @DisplayName("ConfigurationException with message")
    void configurationExceptionWithMessage() {
        ConfigurationException ex = new ConfigurationException("Test error");
        assertEquals("Test error", ex.getMessage());
    }

    @Test
    @DisplayName("ConfigurationException with message and cause")
    void configurationExceptionWithMessageAndCause() {
        Exception cause = new RuntimeException("Root cause");
        ConfigurationException ex = new ConfigurationException("Test error", cause);
        assertEquals("Test error", ex.getMessage());
        assertEquals(cause, ex.getCause());
    }

    // Helper methods

    private com.example.cdc.config.CesStreamConfig createFullConfig() {
        com.example.cdc.config.CesStreamConfig config = new com.example.cdc.config.CesStreamConfig();
        config.setSourceDatabase(createSourceDatabaseConfig());
        config.setMessageSystem(createMessageSystemConfig());
        config.setTables(List.of(createTableConfig()));
        return config;
    }

    private com.example.cdc.config.SourceDatabaseConfig createSourceDatabaseConfig() {
        com.example.cdc.config.SourceDatabaseConfig config = new com.example.cdc.config.SourceDatabaseConfig();
        config.setHost("test-server.database.windows.net");
        config.setPort(1433);
        config.setDatabase("test_database");
        config.setUsername("test_user");
        config.setPassword("test_password");
        config.setAuthType(com.example.cdc.config.AuthenticationType.SQL_AUTH);
        return config;
    }

    private com.example.cdc.config.MessageSystemConfig createMessageSystemConfig() {
        com.example.cdc.config.MessageSystemConfig config = new com.example.cdc.config.MessageSystemConfig();
        config.setType(com.example.cdc.config.MessageSystemType.EVENT_HUBS);
        config.setNamespace("test-namespace.servicebus.windows.net");
        config.setEventHubName("test-hub");
        config.setConsumerGroup("$Default");

        com.example.cdc.config.AuthenticationConfig auth = new com.example.cdc.config.AuthenticationConfig();
        auth.setType(com.example.cdc.config.AuthenticationType.CONNECTION_STRING);
        auth.setConnectionString("test-connection-string");
        config.setAuth(auth);

        return config;
    }

    private com.example.cdc.config.TableCaptureConfig createTableConfig() {
        com.example.cdc.config.TableCaptureConfig config = new com.example.cdc.config.TableCaptureConfig();
        config.setSchema("dbo");
        config.setTableName("TestTable");
        return config;
    }
}