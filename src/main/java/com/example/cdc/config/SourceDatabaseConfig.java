package com.example.cdc.config;

import lombok.Data;

/**
 * Source database configuration for Azure SQL / SQL Server.
 */
@Data
public class SourceDatabaseConfig {

    /**
     * Azure SQL / SQL Server host name.
     * Example: your-server.database.windows.net
     */
    private String host;

    /**
     * Port number, default is 1433.
     */
    private int port = 1433;

    /**
     * Database name.
     */
    private String database;

    /**
     * Username for SQL authentication.
     */
    private String username;

    /**
     * Password for SQL authentication.
     * Can be set via environment variable: ${DB_PASSWORD}
     */
    private String password;

    /**
     * Authentication type.
     */
    private AuthenticationType authType = AuthenticationType.SQL_AUTH;
}