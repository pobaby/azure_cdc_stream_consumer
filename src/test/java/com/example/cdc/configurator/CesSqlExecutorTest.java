package com.example.cdc.configurator;

import com.example.cdc.config.AuthenticationConfig;
import com.example.cdc.config.AuthenticationType;
import com.example.cdc.config.MessageSystemConfig;
import com.example.cdc.config.MessageSystemType;
import com.example.cdc.config.TableCaptureConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

/**
 * Unit tests for CesSqlExecutor using mocks.
 */
class CesSqlExecutorTest {

    @Mock
    private Connection mockConnection;

    @Mock
    private Statement mockStatement;

    @Mock
    private ResultSet mockResultSet;

    private CesSqlExecutor sqlExecutor;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        sqlExecutor = new CesSqlExecutor();
    }

    @Test
    @DisplayName("Create CesSqlExecutor instance")
    void createInstance() {
        assertNotNull(sqlExecutor);
    }

    @Test
    @DisplayName("Enable database CDC successfully")
    void enableDbCdc() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.execute(anyString())).thenReturn(true);

        sqlExecutor.enableDbCdc(mockConnection);

        verify(mockStatement).execute(anyString());
        verify(mockStatement).close();
    }

    @Test
    @DisplayName("Enable database CDC with SQL exception")
    void enableDbCdcWithException() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.execute(anyString())).thenThrow(new SQLException("CDC already enabled"));

        assertThrows(SQLException.class, () -> sqlExecutor.enableDbCdc(mockConnection));
        verify(mockStatement).close();
    }

    @Test
    @DisplayName("Enable table CDC with default schema")
    void enableTableCdcDefaultSchema() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.execute(anyString())).thenReturn(true);

        sqlExecutor.enableTableCdc(mockConnection, "dbo", "TestTable");

        verify(mockStatement).execute(anyString());
        verify(mockStatement).close();
    }

    @Test
    @DisplayName("Enable table CDC with custom schema")
    void enableTableCdcCustomSchema() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.execute(anyString())).thenReturn(true);

        sqlExecutor.enableTableCdc(mockConnection, "sales", "Orders");

        verify(mockStatement).execute(anyString());
        verify(mockStatement).close();
    }

    @Test
    @DisplayName("Enable table CDC with SQL exception")
    void enableTableCdcWithException() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.execute(anyString())).thenThrow(new SQLException("Table not found"));

        assertThrows(SQLException.class, () -> sqlExecutor.enableTableCdc(mockConnection, "dbo", "TestTable"));
        verify(mockStatement).close();
    }

    @Test
    @DisplayName("Configure stream for Event Hubs")
    void configureStreamForEventHubs() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.execute(anyString())).thenReturn(true);

        TableCaptureConfig table = new TableCaptureConfig();
        table.setSchema("dbo");
        table.setTableName("TestTable");

        MessageSystemConfig msgConfig = createEventHubsConfig();

        sqlExecutor.configureStreamForEventHubs(mockConnection, table, msgConfig);

        verify(mockStatement).execute(anyString());
        verify(mockStatement).close();
    }

    @Test
    @DisplayName("Configure stream for Event Hubs with default schema")
    void configureStreamForEventHubsDefaultSchema() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.execute(anyString())).thenReturn(true);

        TableCaptureConfig table = new TableCaptureConfig();
        table.setTableName("TestTable");  // No schema, should default to dbo

        MessageSystemConfig msgConfig = createEventHubsConfig();

        sqlExecutor.configureStreamForEventHubs(mockConnection, table, msgConfig);

        verify(mockStatement).execute(anyString());
        verify(mockStatement).close();
    }

    @Test
    @DisplayName("Configure stream for Event Hubs with SQL exception")
    void configureStreamForEventHubsWithException() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.execute(anyString())).thenThrow(new SQLException("Stream exists"));

        TableCaptureConfig table = new TableCaptureConfig();
        table.setSchema("dbo");
        table.setTableName("TestTable");

        MessageSystemConfig msgConfig = createEventHubsConfig();

        assertThrows(SQLException.class,
            () -> sqlExecutor.configureStreamForEventHubs(mockConnection, table, msgConfig));
        verify(mockStatement).close();
    }

    @Test
    @DisplayName("Configure stream for Kafka")
    void configureStreamForKafka() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.execute(anyString())).thenReturn(true);

        TableCaptureConfig table = new TableCaptureConfig();
        table.setSchema("dbo");
        table.setTableName("TestTable");

        MessageSystemConfig msgConfig = createKafkaConfig();

        sqlExecutor.configureStreamForKafka(mockConnection, table, msgConfig);

        verify(mockStatement).execute(anyString());
        verify(mockStatement).close();
    }

    @Test
    @DisplayName("Configure stream for Kafka with default schema")
    void configureStreamForKafkaDefaultSchema() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.execute(anyString())).thenReturn(true);

        TableCaptureConfig table = new TableCaptureConfig();
        table.setTableName("TestTable");  // No schema

        MessageSystemConfig msgConfig = createKafkaConfig();

        sqlExecutor.configureStreamForKafka(mockConnection, table, msgConfig);

        verify(mockStatement).execute(anyString());
        verify(mockStatement).close();
    }

    @Test
    @DisplayName("Configure stream for Kafka with SQL exception")
    void configureStreamForKafkaWithException() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.execute(anyString())).thenThrow(new SQLException("Kafka config error"));

        TableCaptureConfig table = new TableCaptureConfig();
        table.setSchema("dbo");
        table.setTableName("TestTable");

        MessageSystemConfig msgConfig = createKafkaConfig();

        assertThrows(SQLException.class,
            () -> sqlExecutor.configureStreamForKafka(mockConnection, table, msgConfig));
        verify(mockStatement).close();
    }

    @Test
    @DisplayName("Start stream with default schema")
    void startStreamDefaultSchema() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.execute(anyString())).thenReturn(true);

        sqlExecutor.startStream(mockConnection, "dbo", "TestTable");

        verify(mockStatement).execute(anyString());
        verify(mockStatement).close();
    }

    @Test
    @DisplayName("Start stream with custom schema")
    void startStreamCustomSchema() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.execute(anyString())).thenReturn(true);

        sqlExecutor.startStream(mockConnection, "sales", "Orders");

        verify(mockStatement).execute(anyString());
        verify(mockStatement).close();
    }

    @Test
    @DisplayName("Start stream with SQL exception")
    void startStreamWithException() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.execute(anyString())).thenThrow(new SQLException("Stream not found"));

        assertThrows(SQLException.class, () -> sqlExecutor.startStream(mockConnection, "dbo", "TestTable"));
        verify(mockStatement).close();
    }

    @Test
    @DisplayName("Check CDC enabled - returns true")
    void isCdcEnabledTrue() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.executeQuery(anyString())).thenReturn(mockResultSet);
        when(mockResultSet.next()).thenReturn(true);
        when(mockResultSet.getBoolean("is_cdc_enabled")).thenReturn(true);

        boolean result = sqlExecutor.isCdcEnabled(mockConnection);

        assertTrue(result);
        verify(mockStatement).close();
        verify(mockResultSet).close();
    }

    @Test
    @DisplayName("Check CDC enabled - returns false")
    void isCdcEnabledFalse() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.executeQuery(anyString())).thenReturn(mockResultSet);
        when(mockResultSet.next()).thenReturn(true);
        when(mockResultSet.getBoolean("is_cdc_enabled")).thenReturn(false);

        boolean result = sqlExecutor.isCdcEnabled(mockConnection);

        assertFalse(result);
        verify(mockStatement).close();
        verify(mockResultSet).close();
    }

    @Test
    @DisplayName("Check CDC enabled - no rows returned")
    void isCdcEnabledNoRows() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.executeQuery(anyString())).thenReturn(mockResultSet);
        when(mockResultSet.next()).thenReturn(false);

        boolean result = sqlExecutor.isCdcEnabled(mockConnection);

        assertFalse(result);
        verify(mockStatement).close();
        verify(mockResultSet).close();
    }

    @Test
    @DisplayName("Check CDC enabled with SQL exception")
    void isCdcEnabledWithException() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.executeQuery(anyString())).thenThrow(new SQLException("Query failed"));

        assertThrows(SQLException.class, () -> sqlExecutor.isCdcEnabled(mockConnection));
        verify(mockStatement).close();
    }

    @Test
    @DisplayName("Check table CDC enabled - returns true")
    void isTableCdcEnabledTrue() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.executeQuery(anyString())).thenReturn(mockResultSet);
        when(mockResultSet.next()).thenReturn(true);

        boolean result = sqlExecutor.isTableCdcEnabled(mockConnection, "dbo", "TestTable");

        assertTrue(result);
        verify(mockStatement).close();
        verify(mockResultSet).close();
    }

    @Test
    @DisplayName("Check table CDC enabled - returns false")
    void isTableCdcEnabledFalse() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.executeQuery(anyString())).thenReturn(mockResultSet);
        when(mockResultSet.next()).thenReturn(false);

        boolean result = sqlExecutor.isTableCdcEnabled(mockConnection, "dbo", "TestTable");

        assertFalse(result);
        verify(mockStatement).close();
        verify(mockResultSet).close();
    }

    @Test
    @DisplayName("Check table CDC enabled with custom schema")
    void isTableCdcEnabledCustomSchema() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.executeQuery(anyString())).thenReturn(mockResultSet);
        when(mockResultSet.next()).thenReturn(true);

        boolean result = sqlExecutor.isTableCdcEnabled(mockConnection, "sales", "Orders");

        assertTrue(result);
        verify(mockStatement).close();
        verify(mockResultSet).close();
    }

    @Test
    @DisplayName("Check table CDC enabled with SQL exception")
    void isTableCdcEnabledWithException() throws SQLException {
        when(mockConnection.createStatement()).thenReturn(mockStatement);
        when(mockStatement.executeQuery(anyString())).thenThrow(new SQLException("Query failed"));

        assertThrows(SQLException.class,
            () -> sqlExecutor.isTableCdcEnabled(mockConnection, "dbo", "TestTable"));
        verify(mockStatement).close();
    }

    private MessageSystemConfig createEventHubsConfig() {
        MessageSystemConfig config = new MessageSystemConfig();
        config.setType(MessageSystemType.EVENT_HUBS);
        config.setNamespace("test-namespace.servicebus.windows.net");
        config.setEventHubName("test-hub");

        AuthenticationConfig auth = new AuthenticationConfig();
        auth.setType(AuthenticationType.MANAGED_IDENTITY);
        config.setAuth(auth);

        return config;
    }

    private MessageSystemConfig createKafkaConfig() {
        MessageSystemConfig config = new MessageSystemConfig();
        config.setType(MessageSystemType.KAFKA);
        config.setNamespace("kafka:9092");
        config.setTopic("test-topic");

        AuthenticationConfig auth = new AuthenticationConfig();
        auth.setType(AuthenticationType.SASL_PLAIN);
        config.setAuth(auth);

        return config;
    }
}