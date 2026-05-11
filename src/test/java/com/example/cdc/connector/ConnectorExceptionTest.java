package com.example.cdc.connector;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for ConnectorException.
 */
class ConnectorExceptionTest {

    @Test
    @DisplayName("Create exception with message")
    void createWithMessage() {
        ConnectorException ex = new ConnectorException("Test error");
        assertEquals("Test error", ex.getMessage());
    }

    @Test
    @DisplayName("Create exception with message and cause")
    void createWithMessageAndCause() {
        Exception cause = new RuntimeException("Cause");
        ConnectorException ex = new ConnectorException("Test error", cause);
        assertEquals("Test error", ex.getMessage());
        assertEquals(cause, ex.getCause());
    }
}