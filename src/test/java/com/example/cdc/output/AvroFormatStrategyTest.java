package com.example.cdc.output;

import com.example.cdc.parser.ChangeEvent;
import com.example.cdc.parser.OperationType;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for AvroFormatStrategy.
 */
class AvroFormatStrategyTest {

    private AvroFormatStrategy strategy;

    @BeforeEach
    void setUp() {
        strategy = new AvroFormatStrategy();
    }

    @Test
    @DisplayName("Serialize INSERT event to Avro")
    void serializeInsertEvent() throws OutputException {
        ChangeEvent event = createTestEvent(OperationType.INS);

        byte[] serialized = strategy.serialize(event);

        assertNotNull(serialized);
        assertTrue(serialized.length > 0);
    }

    @Test
    @DisplayName("Serialize UPDATE event to Avro")
    void serializeUpdateEvent() throws OutputException {
        ChangeEvent event = createTestEvent(OperationType.UPD);

        byte[] serialized = strategy.serialize(event);

        assertNotNull(serialized);
        assertTrue(serialized.length > 0);
    }

    @Test
    @DisplayName("Serialize DELETE event to Avro")
    void serializeDeleteEvent() throws OutputException {
        ChangeEvent event = createTestEvent(OperationType.DEL);

        byte[] serialized = strategy.serialize(event);

        assertNotNull(serialized);
        assertTrue(serialized.length > 0);
    }

    @Test
    @DisplayName("Serialize batch of events to Avro")
    void serializeBatch() throws OutputException {
        ChangeEvent event1 = createTestEvent(OperationType.INS);
        ChangeEvent event2 = createTestEvent(OperationType.UPD);

        byte[] serialized = strategy.serializeBatch(List.of(event1, event2));

        assertNotNull(serialized);
        assertTrue(serialized.length > 0);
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
        assertEquals("avro", strategy.getFormatName());
    }

    @Test
    @DisplayName("Return correct file extension")
    void getFileExtension() {
        assertEquals(".avro", strategy.getFileExtension());
    }

    @Test
    @DisplayName("Return valid Avro schema")
    void getSchema() {
        Schema schema = strategy.getSchema();

        assertNotNull(schema);
        assertEquals("ChangeEvent", schema.getName());
        assertEquals("com.example.cdc", schema.getNamespace());
    }

    // Helper method to create test event

    private ChangeEvent createTestEvent(OperationType operation) {
        ChangeEvent event = new ChangeEvent();
        event.setEventId("test-id-" + operation.getCesValue());
        event.setEventTime(Instant.now());
        event.setOperation(operation);
        event.setDatabase("test_db");
        event.setSchema("dbo");
        event.setTableName("TestTable");

        Map<String, Object> primaryKey = new HashMap<>();
        primaryKey.put("id", 100);
        event.setPrimaryKey(primaryKey);

        if (operation == OperationType.INS || operation == OperationType.UPD) {
            Map<String, Object> data = new HashMap<>();
            data.put("id", 100);
            data.put("name", "Test");
            event.setData(data);
        }

        if (operation == OperationType.UPD || operation == OperationType.DEL) {
            Map<String, Object> oldData = new HashMap<>();
            oldData.put("id", 100);
            event.setOldData(oldData);
        }

        event.setCommitLsn("0000002C:00000300:017C");
        event.setCommitTime(Instant.now());

        return event;
    }
}