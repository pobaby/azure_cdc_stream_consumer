package com.example.cdc.config;

import lombok.Data;

/**
 * Authentication configuration for message system.
 */
@Data
public class AuthenticationConfig {

    /**
     * Authentication type.
     */
    private AuthenticationType type;

    /**
     * Connection string (for Event Hubs connection_string auth).
     */
    private String connectionString;

    /**
     * Username (for SASL_PLAIN Kafka auth).
     */
    private String username;

    /**
     * Password (for SASL_PLAIN Kafka auth).
     */
    private String password;
}