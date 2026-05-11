package com.example.cdc.parser;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for OperationType enum.
 */
class OperationTypeTest {

    @Test
    @DisplayName("Parse operation type from CES value")
    void fromCesValue() {
        assertEquals(OperationType.INS, OperationType.fromCesValue("INS"));
        assertEquals(OperationType.UPD, OperationType.fromCesValue("UPD"));
        assertEquals(OperationType.DEL, OperationType.fromCesValue("DEL"));

        // Case insensitive
        assertEquals(OperationType.INS, OperationType.fromCesValue("ins"));
        assertEquals(OperationType.UPD, OperationType.fromCesValue("upd"));
    }

    @Test
    @DisplayName("Throw exception for unknown operation type")
    void fromCesValueUnknown() {
        assertThrows(IllegalArgumentException.class, () -> {
            OperationType.fromCesValue("UNKNOWN");
        });
    }

    @Test
    @DisplayName("Get CES value")
    void getCesValue() {
        assertEquals("INS", OperationType.INS.getCesValue());
        assertEquals("UPD", OperationType.UPD.getCesValue());
        assertEquals("DEL", OperationType.DEL.getCesValue());
    }

    @Test
    @DisplayName("Get display value")
    void getDisplayValue() {
        assertEquals("INSERT", OperationType.INS.getDisplayValue());
        assertEquals("UPDATE", OperationType.UPD.getDisplayValue());
        assertEquals("DELETE", OperationType.DEL.getDisplayValue());
    }
}