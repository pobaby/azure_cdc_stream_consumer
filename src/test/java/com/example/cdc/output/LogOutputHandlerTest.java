package com.example.cdc.output;

import com.example.cdc.config.OutputConfig;
import com.example.cdc.parser.ChangeEvent;
import com.example.cdc.parser.OperationType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for LogOutputHandler.
 */
class LogOutputHandlerTest {

    private LogOutputHandler handler;
    private OutputConfig config;

    @BeforeEach
    void setUp() {
        handler = new LogOutputHandler();
        config = new OutputConfig();
        config.setFormat("json");
    }

    @Test
    @DisplayName("Initialize handler")
    void initializeHandler() throws OutputException {
        handler.initialize(config);
        // Should not throw exception
    }

    @Test
    @DisplayName("Output single event")
    void outputSingleEvent() throws OutputException {
        handler.initialize(config);

        ChangeEvent event = createTestEvent(OperationType.INS);
        handler.output(event);

        // Log output should succeed without exception
    }

    @Test
    @DisplayName("Output null event is ignored")
    void outputNullEvent() throws OutputException {
        handler.initialize(config);
        handler.output(null);
        // Should not throw exception
    }

    @Test
    @DisplayName("Output batch of events")
    void outputBatchEvents() throws OutputException {
        handler.initialize(config);

        ChangeEvent event1 = createTestEvent(OperationType.INS);
        ChangeEvent event2 = createTestEvent(OperationType.UPD);

        handler.outputBatch(List.of(event1, event2));
        // Should not throw exception
    }

    @Test
    @DisplayName("Output empty batch is ignored")
    void outputEmptyBatch() throws OutputException {
        handler.initialize(config);
        handler.outputBatch(List.of());
        handler.outputBatch(null);
        // Should not throw exception
    }

    @Test
    @DisplayName("Close handler")
    void closeHandler() throws OutputException {
        handler.initialize(config);
        handler.close();
        // Should not throw exception
    }

    private ChangeEvent createTestEvent(OperationType operation) {
        ChangeEvent event = new ChangeEvent();
        event.setEventId("test-id-" + System.currentTimeMillis());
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

        return event;
    }
}