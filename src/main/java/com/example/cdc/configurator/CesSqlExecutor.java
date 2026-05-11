package com.example.cdc.configurator;

import com.example.cdc.config.AuthenticationType;
import com.example.cdc.config.CesStreamConfig;
import com.example.cdc.config.MessageSystemConfig;
import com.example.cdc.config.MessageSystemType;
import com.example.cdc.config.OutputConfig;
import com.example.cdc.config.TableCaptureConfig;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * Executes SQL commands for configuring CES (Change Event Streaming) on Azure SQL.
 */
public class CesSqlExecutor {

    private static final Logger log = LoggerFactory.getLogger(CesSqlExecutor.class);

    private final Gson gson = new GsonBuilder().create();

    /**
     * Enable CDC for the database.
     *
     * @param conn database connection
     * @throws SQLException if execution fails
     */
    public void enableDbCdc(Connection conn) throws SQLException {
        String sql = "EXEC sys.sp_cdc_enable_db";
        executeSql(conn, sql, "Enable database CDC");
    }

    /**
     * Enable CDC for a specific table.
     *
     * @param conn   database connection
     * @param schema table schema
     * @param table  table name
     * @throws SQLException if execution fails
     */
    public void enableTableCdc(Connection conn, String schema, String table) throws SQLException {
        String sql = String.format(
            "EXEC sys.sp_cdc_enable_table @source_schema = N'%s', @source_table = N'%s', @role_name = NULL",
            schema, table
        );
        executeSql(conn, sql, "Enable table CDC for " + schema + "." + table);
    }

    /**
     * Configure CDC Stream for Event Hubs.
     *
     * @param conn     database connection
     * @param table    table configuration
     * @param msgConfig message system configuration
     * @throws SQLException if execution fails
     */
    public void configureStreamForEventHubs(Connection conn, TableCaptureConfig table,
                                            MessageSystemConfig msgConfig) throws SQLException {
        String sinkConfig = buildEventHubsSinkConfig(msgConfig);
        String schema = getSchema(table);
        String streamName = buildStreamName(schema, table.getTableName());

        String sql = String.format(
            "EXEC sys.sp_cdc_configure_stream " +
            "@source_schema = N'%s', @source_table = N'%s', " +
            "@stream_name = N'%s', @sink_type = 'eventhub', " +
            "@sink_configuration = N'%s'",
            schema,
            table.getTableName(),
            streamName,
            sinkConfig
        );
        executeSql(conn, sql, "Configure Event Hubs stream for " + schema + "." + table.getTableName());
    }

    /**
     * Configure CDC Stream for Kafka.
     *
     * @param conn     database connection
     * @param table    table configuration
     * @param msgConfig message system configuration
     * @throws SQLException if execution fails
     */
    public void configureStreamForKafka(Connection conn, TableCaptureConfig table,
                                        MessageSystemConfig msgConfig) throws SQLException {
        String sinkConfig = buildKafkaSinkConfig(msgConfig);
        String schema = getSchema(table);
        String streamName = buildStreamName(schema, table.getTableName());

        String sql = String.format(
            "EXEC sys.sp_cdc_configure_stream " +
            "@source_schema = N'%s', @source_table = N'%s', " +
            "@stream_name = N'%s', @sink_type = 'kafka', " +
            "@sink_configuration = N'%s'",
            schema,
            table.getTableName(),
            streamName,
            sinkConfig
        );
        executeSql(conn, sql, "Configure Kafka stream for " + schema + "." + table.getTableName());
    }

    /**
     * Start the CDC Stream.
     *
     * @param conn      database connection
     * @param schema    table schema
     * @param tableName table name
     * @throws SQLException if execution fails
     */
    public void startStream(Connection conn, String schema, String tableName) throws SQLException {
        String streamName = buildStreamName(schema, tableName);
        String sql = String.format(
            "EXEC sys.sp_cdc_start_stream @stream_name = N'%s'",
            streamName
        );
        executeSql(conn, sql, "Start stream " + streamName);
    }

    /**
     * Check if CDC is enabled for the database.
     *
     * @param conn database connection
     * @return true if CDC is enabled
     * @throws SQLException if query fails
     */
    public boolean isCdcEnabled(Connection conn) throws SQLException {
        String sql = "SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()";
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            if (rs.next()) {
                return rs.getBoolean("is_cdc_enabled");
            }
        }
        return false;
    }

    /**
     * Check if CDC is enabled for a specific table.
     *
     * @param conn   database connection
     * @param schema table schema
     * @param table  table name
     * @return true if CDC is enabled for the table
     * @throws SQLException if query fails
     */
    public boolean isTableCdcEnabled(Connection conn, String schema, String table) throws SQLException {
        String sql = String.format(
            "SELECT 1 FROM sys.tables t " +
            "JOIN sys.change_tables ct ON t.object_id = ct.source_object_id " +
            "WHERE t.name = N'%s' AND SCHEMA_NAME(t.schema_id) = N'%s'",
            table, schema
        );
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            return rs.next();
        }
    }

    /**
     * Build Event Hubs sink configuration JSON.
     */
    private String buildEventHubsSinkConfig(MessageSystemConfig config) {
        JsonObject json = new JsonObject();
        json.addProperty("namespace", config.getNamespace());
        json.addProperty("event_hub_name", config.getEventHubName());

        JsonObject auth = new JsonObject();
        auth.addProperty("type", config.getAuth().getType().getValue());
        json.add("authentication", auth);

        return gson.toJson(json);
    }

    /**
     * Build Kafka sink configuration JSON.
     */
    private String buildKafkaSinkConfig(MessageSystemConfig config) {
        JsonObject json = new JsonObject();
        json.addProperty("bootstrap_servers", config.getNamespace());
        json.addProperty("topic", config.getTopic());

        JsonObject auth = new JsonObject();
        auth.addProperty("type", config.getAuth().getType().getValue());
        json.add("authentication", auth);

        return gson.toJson(json);
    }

    /**
     * Execute SQL and log the operation.
     */
    private void executeSql(Connection conn, String sql, String description) throws SQLException {
        log.info("Executing: {}", description);
        try (Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
            log.info("Successfully completed: {}", description);
        } catch (SQLException e) {
            log.error("Failed to execute: {} - Error: {}", description, e.getMessage());
            throw e;
        }
    }

    /**
     * Get schema from table config, defaulting to "dbo" if null.
     */
    private String getSchema(TableCaptureConfig table) {
        return table.getSchema() != null ? table.getSchema() : "dbo";
    }

    /**
     * Build stream name from schema and table name.
     * Format: schema_tableName_stream
     */
    private String buildStreamName(String schema, String tableName) {
        return schema + "_" + tableName + "_stream";
    }
}