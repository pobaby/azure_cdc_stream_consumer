package com.example.cdc.output;

import com.example.cdc.parser.ChangeEvent;
import com.example.cdc.parser.OperationType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for SimplifiedJsonFormatStrategy.
 */
class SimplifiedJsonFormatStrategyTest {

    private SimplifiedJsonFormatStrategy strategy;

    @BeforeEach
    void setUp() {
        strategy = new SimplifiedJsonFormatStrategy();
    }

    @Test
    @DisplayName("Serialize INSERT event to JSON")
    void serializeInsertEvent() throws OutputException {
        ChangeEvent event = createInsertEvent();

        byte[] serialized = strategy.serialize(event);

        assertNotNull(serialized);
        String json = new String(serialized, StandardCharsets.UTF_8);

        // Verify key fields
        assertTrue(json.contains("\"eventId\":\"test-id-1\""));
        assertTrue(json.contains("\"operation\":\"INSERT\""));
        assertTrue(json.contains("\"database\":\"test_db\""));
        assertTrue(json.contains("\"schema\":\"dbo\""));
        assertTrue(json.contains("\"table\":\"TestTable\""));
        assertTrue(json.contains("\"primaryKey\":"));
        assertTrue(json.contains("\"data\":"));
        assertTrue(json.contains("\"oldData\":null"));  // INSERT has null oldData
    }

    @Test
    @DisplayName("Serialize UPDATE event to JSON")
    void serializeUpdateEvent() throws OutputException {
        ChangeEvent event = createUpdateEvent();

        byte[] serialized = strategy.serialize(event);

        assertNotNull(serialized);
        String json = new String(serialized, StandardCharsets.UTF_8);

        // UPDATE should have both data and oldData
        assertTrue(json.contains("\"operation\":\"UPDATE\""));
        assertTrue(json.contains("\"data\":"));
        assertTrue(json.contains("\"oldData\":"));  // UPDATE has oldData
    }

    @Test
    @DisplayName("Serialize DELETE event to JSON")
    void serializeDeleteEvent() throws OutputException {
        ChangeEvent event = createDeleteEvent();

        byte[] serialized = strategy.serialize(event);

        assertNotNull(serialized);
        String json = new String(serialized, StandardCharsets.UTF_8);

        // DELETE should have oldData but null data
        assertTrue(json.contains("\"operation\":\"DELETE\""));
        assertTrue(json.contains("\"data\":null"));  // DELETE has null data
        assertTrue(json.contains("\"oldData\":"));  // DELETE has oldData
    }

    @Test
    @DisplayName("Serialize batch of events to JSON")
    void serializeBatch() throws OutputException {
        ChangeEvent event1 = createInsertEvent();
        ChangeEvent event2 = createUpdateEvent();

        byte[] serialized = strategy.serializeBatch(List.of(event1, event2));

        assertNotNull(serialized);
        String json = new String(serialized, StandardCharsets.UTF_8);

        // Should be a JSON array
        assertTrue(json.startsWith("["));
        assertTrue(json.endsWith("]"));
        assertTrue(json.contains("\"operation\":\"INSERT\""));
        assertTrue(json.contains("\"operation\":\"UPDATE\""));
    }

    @Test
    @DisplayName("Throw exception for null event")
    void throwExceptionForNullEvent() {
        assertThrows(OutputException.class, () -> {
            strategy.serialize(null);
        });
    }

    @Test
    @DisplayName("Throw exception for null batch")
    void throwExceptionForNullBatch() {
        assertThrows(OutputException.class, () -> {
            strategy.serializeBatch(null);
        });
    }

    @Test
    @DisplayName("Throw exception for empty batch")
    void throwExceptionForEmptyBatch() {
        assertThrows(OutputException.class, () -> {
            strategy.serializeBatch(List.of());
        });
    }

    @Test
    @DisplayName("Return correct format name")
    void getFormatName() {
        assertEquals("json", strategy.getFormatName());
    }

    @Test
    @DisplayName("Return correct file extension")
    void getFileExtension() {
        assertEquals(".json", strategy.getFileExtension());
    }

    // Helper methods to create test events

    private ChangeEvent createInsertEvent() {
        ChangeEvent event = new ChangeEvent();
        event.setEventId("test-id-1");
        event.setEventTime(Instant.parse("2025-03-14T16:45:20.650Z"));
        event.setOperation(OperationType.INS);
        event.setDatabase("test_db");
        event.setSchema("dbo");
        event.setTableName("TestTable");

        Map<String, Object> primaryKey = new HashMap<>();
        primaryKey.put("id", 100);
        event.setPrimaryKey(primaryKey);

        Map<String, Object> data = new HashMap<>();
        data.put("id", 100);
        data.put("name", "Test Name");
        event.setData(data);

        event.setCommitLsn("0000002C:00000300:017C");
        event.setCommitTime(Instant.parse("2025-03-14T16:45:20.650Z"));

        return event;
    }

    private ChangeEvent createUpdateEvent() {
        ChangeEvent event = new ChangeEvent();
        event.setEventId("test-id-2");
        event.setEventTime(Instant.parse("2025-03-14T16:50:30.123Z"));
        event.setOperation(OperationType.UPD);
        event.setDatabase("test_db");
        event.setSchema("dbo");
        event.setTableName("TestTable");

        Map<String, Object> primaryKey = new HashMap<>();
        primaryKey.put("id", 100);
        event.setPrimaryKey(primaryKey);

        Map<String, Object> oldData = new HashMap<>();
        oldData.put("id", 100);
        oldData.put("quantity", 1);
        event.setOldData(oldData);

        Map<String, Object> data = new HashMap<>();
        data.put("id", 100);
        data.put("quantity", 5);
        event.setData(data);

        return event;
    }

    private ChangeEvent createDeleteEvent() {
        ChangeEvent event = new ChangeEvent();
        event.setEventId("test-id-3");
        event.setEventTime(Instant.parse("2025-03-14T17:00:00.500Z"));
        event.setOperation(OperationType.DEL);
        event.setDatabase("test_db");
        event.setSchema("dbo");
        event.setTableName("TestTable");

        Map<String, Object> primaryKey = new HashMap<>();
        primaryKey.put("id", 100);
        event.setPrimaryKey(primaryKey);

        Map<String, Object> oldData = new HashMap<>();
        oldData.put("id", 100);
        event.setOldData(oldData);

        return event;
    }
}