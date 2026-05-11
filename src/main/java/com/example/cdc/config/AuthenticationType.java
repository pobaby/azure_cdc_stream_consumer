package com.example.cdc.config;

/**
 * Authentication type enum for Azure SQL and Event Hubs.
 */
public enum AuthenticationType {

    /**
     * SQL Server authentication with username and password.
     */
    SQL_AUTH("SQL_AUTH"),

    /**
     * Azure Managed Identity authentication.
     */
    MANAGED_IDENTITY("MANAGED_IDENTITY"),

    /**
     * Connection string authentication (for Event Hubs).
     */
    CONNECTION_STRING("CONNECTION_STRING"),

    /**
     * SASL PLAIN authentication (for Kafka).
     */
    SASL_PLAIN("SASL_PLAIN");

    private final String value;

    AuthenticationType(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    public static AuthenticationType fromValue(String value) {
        for (AuthenticationType type : values()) {
            if (type.value.equalsIgnoreCase(value)) {
                return type;
            }
        }
        throw new IllegalArgumentException("Unknown authentication type: " + value);
    }
}