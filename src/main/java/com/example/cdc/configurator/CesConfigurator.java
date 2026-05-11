package com.example.cdc.configurator;

import com.example.cdc.config.AuthenticationType;
import com.example.cdc.config.CesStreamConfig;
import com.example.cdc.config.MessageSystemConfig;
import com.example.cdc.config.MessageSystemType;
import com.example.cdc.config.SourceDatabaseConfig;
import com.example.cdc.config.TableCaptureConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

/**
 * Configurator for CDC Stream (CES) on Azure SQL.
 * Automates the setup of Change Event Streaming for specified tables.
 */
public class CesConfigurator {

    private static final Logger log = LoggerFactory.getLogger(CesConfigurator.class);

    private final CesSqlExecutor sqlExecutor;

    public CesConfigurator() {
        this.sqlExecutor = new CesSqlExecutor();
    }

    /**
     * Configure CES for all tables specified in the configuration.
     *
     * @param config the CES stream configuration
     * @throws ConfigurationException if configuration fails
     */
    public void configure(CesStreamConfig config) throws ConfigurationException {
        validateConfig(config);

        try (Connection conn = connectToDatabase(config.getSourceDatabase())) {
            log.info("Connected to database: {}", config.getSourceDatabase().getDatabase());

            // Enable CDC for database if not already enabled
            if (!sqlExecutor.isCdcEnabled(conn)) {
                log.info("Enabling CDC for database...");
                sqlExecutor.enableDbCdc(conn);
            } else {
                log.info("CDC already enabled for database");
            }

            // Configure each table
            for (TableCaptureConfig table : config.getTables()) {
                configureTable(conn, table, config.getMessageSystem());
            }

            log.info("CES configuration completed successfully");

        } catch (SQLException e) {
            throw new ConfigurationException("Failed to configure CES: " + e.getMessage(), e);
        }
    }

    /**
     * Configure CES for a single table.
     */
    private void configureTable(Connection conn, TableCaptureConfig table,
                                MessageSystemConfig msgConfig) throws SQLException, ConfigurationException {
        String schema = table.getSchema() != null ? table.getSchema() : "dbo";
        String tableName = table.getTableName();

        log.info("Configuring table: {}.{}", schema, tableName);

        // 1. Enable CDC for table if not already enabled
        if (!sqlExecutor.isTableCdcEnabled(conn, schema, tableName)) {
            log.info("Enabling CDC for table {}.{}", schema, tableName);
            sqlExecutor.enableTableCdc(conn, schema, tableName);
        } else {
            log.info("CDC already enabled for table {}.{}", schema, tableName);
        }

        // 2. Configure stream based on message system type
        if (msgConfig.getType() == MessageSystemType.EVENT_HUBS) {
            sqlExecutor.configureStreamForEventHubs(conn, table, msgConfig);
        } else if (msgConfig.getType() == MessageSystemType.KAFKA) {
            sqlExecutor.configureStreamForKafka(conn, table, msgConfig);
        } else {
            throw new ConfigurationException("Unsupported message system type: " + msgConfig.getType());
        }

        // 3. Start the stream
        sqlExecutor.startStream(conn, schema, tableName);
    }

    /**
     * Connect to the source database.
     */
    private Connection connectToDatabase(SourceDatabaseConfig dbConfig) throws SQLException, ConfigurationException {
        String url = buildConnectionString(dbConfig);

        if (dbConfig.getAuthType() == AuthenticationType.SQL_AUTH) {
            return DriverManager.getConnection(url, dbConfig.getUsername(), dbConfig.getPassword());
        } else if (dbConfig.getAuthType() == AuthenticationType.MANAGED_IDENTITY) {
            // For managed identity, use access token
            // Note: This requires Azure Identity SDK integration
            // For simplicity, we use connection string with access token pattern
            String accessToken = getManagedIdentityToken();
            url += ";accessToken=" + accessToken;
            return DriverManager.getConnection(url);
        } else {
            throw new ConfigurationException("Unsupported authentication type: " + dbConfig.getAuthType());
        }
    }

    /**
     * Build JDBC connection string.
     */
    private String buildConnectionString(SourceDatabaseConfig dbConfig) {
        String host = dbConfig.getHost();
        int port = dbConfig.getPort() > 0 ? dbConfig.getPort() : 1433;
        String database = dbConfig.getDatabase();

        return String.format(
            "jdbc:sqlserver://%s:%d;database=%s;encrypt=true;trustServerCertificate=false;",
            host, port, database
        );
    }

    /**
     * Get managed identity access token.
     * Note: In production, this would use Azure Identity SDK.
     */
    private String getManagedIdentityToken() throws ConfigurationException {
        // Placeholder - in production, use:
        // DefaultAzureCredential credential = new DefaultAzureCredentialBuilder().build();
        // Token token = credential.getToken(new TokenRequestContext().addScopes("https://database.windows.net/.default"));
        log.warn("Managed identity token retrieval not implemented - returning placeholder");
        throw new ConfigurationException("Managed identity authentication requires Azure Identity SDK integration");
    }

    /**
     * Validate the configuration before proceeding.
     */
    private void validateConfig(CesStreamConfig config) throws ConfigurationException {
        if (config == null) {
            throw new ConfigurationException("Configuration is null");
        }
        if (config.getSourceDatabase() == null) {
            throw new ConfigurationException("Source database configuration is required");
        }
        if (config.getSourceDatabase().getHost() == null || config.getSourceDatabase().getHost().isEmpty()) {
            throw new ConfigurationException("Database host is required");
        }
        if (config.getSourceDatabase().getDatabase() == null || config.getSourceDatabase().getDatabase().isEmpty()) {
            throw new ConfigurationException("Database name is required");
        }
        if (config.getMessageSystem() == null) {
            throw new ConfigurationException("Message system configuration is required");
        }
        if (config.getTables() == null || config.getTables().isEmpty()) {
            throw new ConfigurationException("At least one table must be specified");
        }
    }

    /**
     * Verify that CES streams are running correctly.
     *
     * @param config the configuration to verify
     * @return true if all streams are healthy
     * @throws ConfigurationException if verification fails
     */
    public boolean verifyStreams(CesStreamConfig config) throws ConfigurationException {
        // Placeholder for stream verification logic
        // In production, would query sys.change_tables and stream status
        log.info("Stream verification - implementation pending");
        return true;
    }
}