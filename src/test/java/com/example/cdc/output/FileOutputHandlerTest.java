package com.example.cdc.output;

import com.example.cdc.config.OutputConfig;
import com.example.cdc.parser.ChangeEvent;
import com.example.cdc.parser.OperationType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for FileOutputHandler.
 */
class FileOutputHandlerTest {

    private FileOutputHandler handler;

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        handler = new FileOutputHandler();
    }

    @Test
    @DisplayName("Initialize with JSON format")
    void initializeWithJsonFormat() throws OutputException {
        OutputConfig config = new OutputConfig();
        config.setOutputPath(tempDir.toString());
        config.setFormat("json");

        handler.initialize(config);

        // Verify directory was created
        assertTrue(tempDir.toFile().exists());
    }

    @Test
    @DisplayName("Initialize with Avro format")
    void initializeWithAvroFormat() throws OutputException {
        OutputConfig config = new OutputConfig();
        config.setOutputPath(tempDir.toString());
        config.setFormat("avro");

        handler.initialize(config);

        assertTrue(tempDir.toFile().exists());
    }

    @Test
    @DisplayName("Output single event to JSON file")
    void outputSingleEventToJson() throws OutputException, IOException {
        OutputConfig config = new OutputConfig();
        config.setOutputPath(tempDir.toString());
        config.setFormat("json");
        handler.initialize(config);

        ChangeEvent event = createTestEvent(OperationType.INS);

        handler.output(event);

        // Verify file was created and contains content
        Path outputFile = findOutputFile(tempDir, ".json");
        assertNotNull(outputFile);
        String content = Files.readString(outputFile);
        assertTrue(content.contains("INSERT"));
    }

    @Test
    @DisplayName("Output batch of events to JSON file")
    void outputBatchToJson() throws OutputException, IOException {
        OutputConfig config = new OutputConfig();
        config.setOutputPath(tempDir.toString());
        config.setFormat("json");
        handler.initialize(config);

        ChangeEvent event1 = createTestEvent(OperationType.INS);
        ChangeEvent event2 = createTestEvent(OperationType.UPD);

        handler.outputBatch(List.of(event1, event2));

        Path outputFile = findOutputFile(tempDir, ".json");
        assertNotNull(outputFile);
        String content = Files.readString(outputFile);
        assertTrue(content.contains("INSERT"));
        assertTrue(content.contains("UPDATE"));
    }

    @Test
    @DisplayName("Output single event to Avro file")
    void outputSingleEventToAvro() throws OutputException, IOException {
        OutputConfig config = new OutputConfig();
        config.setOutputPath(tempDir.toString());
        config.setFormat("avro");
        handler.initialize(config);

        ChangeEvent event = createTestEvent(OperationType.INS);

        handler.output(event);

        Path outputFile = findOutputFile(tempDir, ".avro");
        assertNotNull(outputFile);
        assertTrue(Files.size(outputFile) > 0);
    }

    @Test
    @DisplayName("Throw exception for null config")
    void throwExceptionForNullConfig() {
        assertThrows(OutputException.class, () -> {
            handler.initialize(null);
        });
    }

    @Test
    @DisplayName("Throw exception for unsupported format")
    void throwExceptionForUnsupportedFormat() {
        OutputConfig config = new OutputConfig();
        config.setOutputPath(tempDir.toString());
        config.setFormat("unsupported");

        assertThrows(OutputException.class, () -> {
            handler.initialize(config);
        });
    }

    @Test
    @DisplayName("Throw exception for null event")
    void throwExceptionForNullEvent() throws OutputException {
        OutputConfig config = new OutputConfig();
        config.setOutputPath(tempDir.toString());
        config.setFormat("json");
        handler.initialize(config);

        assertThrows(OutputException.class, () -> {
            handler.output(null);
        });
    }

    @Test
    @DisplayName("Close handler gracefully")
    void closeHandler() throws OutputException {
        OutputConfig config = new OutputConfig();
        config.setOutputPath(tempDir.toString());
        config.setFormat("json");
        handler.initialize(config);

        handler.close();
        // Should not throw any exception
    }

    @Test
    @DisplayName("Get available formats")
    void getAvailableFormats() {
        List<String> formats = FileOutputHandler.getAvailableFormats();

        assertNotNull(formats);
        assertTrue(formats.contains("json"));
        assertTrue(formats.contains("avro"));
    }

    // Helper methods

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

        if (operation == OperationType.UPD || operation == OperationType.DEL) {
            Map<String, Object> oldData = new HashMap<>();
            oldData.put("id", 100);
            event.setOldData(oldData);
        }

        return event;
    }

    private Path findOutputFile(Path directory, String extension) throws IOException {
        for (Path file : Files.list(directory).toList()) {
            if (file.toString().endsWith(extension)) {
                return file;
            }
        }
        return null;
    }
}