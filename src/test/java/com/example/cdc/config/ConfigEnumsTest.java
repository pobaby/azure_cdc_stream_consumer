package com.example.cdc.config;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for configuration enums.
 */
class ConfigEnumsTest {

    @Test
    @DisplayName("AuthenticationType fromValue should return correct enum")
    void authenticationTypeFromValue() {
        assertEquals(AuthenticationType.SQL_AUTH, AuthenticationType.fromValue("SQL_AUTH"));
        assertEquals(AuthenticationType.MANAGED_IDENTITY, AuthenticationType.fromValue("MANAGED_IDENTITY"));
        assertEquals(AuthenticationType.CONNECTION_STRING, AuthenticationType.fromValue("CONNECTION_STRING"));
        assertEquals(AuthenticationType.SASL_PLAIN, AuthenticationType.fromValue("SASL_PLAIN"));
        // Case insensitive
        assertEquals(AuthenticationType.SQL_AUTH, AuthenticationType.fromValue("sql_auth"));
    }

    @Test
    @DisplayName("AuthenticationType fromValue should throw for unknown value")
    void authenticationTypeFromValueUnknown() {
        assertThrows(IllegalArgumentException.class, () -> {
            AuthenticationType.fromValue("unknown");
        });
    }

    @Test
    @DisplayName("MessageSystemType fromValue should return correct enum")
    void messageSystemTypeFromValue() {
        assertEquals(MessageSystemType.EVENT_HUBS, MessageSystemType.fromValue("EVENT_HUBS"));
        assertEquals(MessageSystemType.KAFKA, MessageSystemType.fromValue("KAFKA"));
    }

    @Test
    @DisplayName("OutputType fromValue should return correct enum")
    void outputTypeFromValue() {
        assertEquals(OutputType.FILE, OutputType.fromValue("FILE"));
        assertEquals(OutputType.QUEUE, OutputType.fromValue("QUEUE"));
        assertEquals(OutputType.LOG, OutputType.fromValue("LOG"));
    }

    @Test
    @DisplayName("AuthenticationType getValue should return correct string")
    void authenticationTypeGetValue() {
        assertEquals("SQL_AUTH", AuthenticationType.SQL_AUTH.getValue());
        assertEquals("MANAGED_IDENTITY", AuthenticationType.MANAGED_IDENTITY.getValue());
    }
}