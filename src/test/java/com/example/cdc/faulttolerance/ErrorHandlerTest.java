package com.example.cdc.faulttolerance;

import com.example.cdc.parser.ParseException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for ErrorHandler.
 */
class ErrorHandlerTest {

    private ErrorHandler errorHandler;

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        errorHandler = new ErrorHandler(tempDir);
    }

    @Test
    @DisplayName("Should not stop application initially")
    void shouldNotStopApplicationInitially() {
        assertFalse(errorHandler.shouldStopApplication());
    }

    @Test
    @DisplayName("Reset clears stop flag")
    void resetClearsStopFlag() {
        errorHandler.reset();
        assertFalse(errorHandler.shouldStopApplication());
    }

    @Test
    @DisplayName("Handle retryable error with success")
    void handleRetryableErrorWithSuccess() {
        // Create a retryable error (contains timeout in message)
        Exception retryableError = new RuntimeException("connection timeout");

        Checkpoint checkpoint = createTestCheckpoint();

        // Should attempt retry (may succeed or fail based on test setup)
        boolean shouldContinue = errorHandler.handleError("test message", retryableError, checkpoint, null);

        // After retries, should stop (since we can't actually retry successfully in test)
        assertFalse(shouldContinue);
        assertTrue(errorHandler.shouldStopApplication());
    }

    @Test
    @DisplayName("Handle non-retryable error")
    void handleNonRetryableError() {
        // Parsing errors are not retryable
        ParseException parseError = new ParseException("Invalid JSON format");

        Checkpoint checkpoint = createTestCheckpoint();
        boolean[] stopCalled = {false};

        boolean shouldContinue = errorHandler.handleError(
            "invalid message",
            parseError,
            checkpoint,
            v -> stopCalled[0] = true
        );

        assertFalse(shouldContinue);
        assertTrue(errorHandler.shouldStopApplication());
        assertTrue(stopCalled[0]);
    }

    @Test
    @DisplayName("Error log file created")
    void errorLogFileCreated() {
        Exception error = new RuntimeException("Test error");
        Checkpoint checkpoint = createTestCheckpoint();

        errorHandler.handleError("test message", error, checkpoint, null);

        // Check error log file exists
        Path errorDir = tempDir.resolve("errors");
        assertTrue(errorDir.toFile().exists());

        // Check critical log exists
        String fileName = "critical_errors_" + LocalDate.now() + ".json";
        Path errorLog = errorDir.resolve(fileName);
        assertTrue(errorLog.toFile().exists());
    }

    @Test
    @DisplayName("Failed message saved")
    void failedMessageSaved() throws IOException {
        String rawMessage = "{\"test\": \"message\"}";
        Exception error = new RuntimeException("Test error");
        Checkpoint checkpoint = createTestCheckpoint();

        errorHandler.handleError(rawMessage, error, checkpoint, null);

        // Check failed message file exists
        Path errorDir = tempDir.resolve("errors");
        String fileNamePattern = "failed_message_";

        // Find the failed message file
        boolean found = false;
        for (Path file : Files.list(errorDir).toList()) {
            if (file.getFileName().toString().startsWith(fileNamePattern)) {
                found = true;
                String content = Files.readString(file);
                assertEquals(rawMessage, content);
            }
        }
        assertTrue(found, "Failed message file should exist");
    }

    @Test
    @DisplayName("Last checkpoint saved")
    void lastCheckpointSaved() throws IOException {
        Checkpoint checkpoint = createTestCheckpoint();
        Exception error = new RuntimeException("Test error");

        errorHandler.handleError("test", error, checkpoint, null);

        // Check last successful checkpoint file
        Path checkpointDir = tempDir.resolve("checkpoint");
        Path lastCheckpointFile = checkpointDir.resolve("last_successful_checkpoint.json");
        assertTrue(lastCheckpointFile.toFile().exists());

        String content = Files.readString(lastCheckpointFile);
        assertTrue(content.contains("EVENT_HUBS"));
    }

    @Test
    @DisplayName("Critical log file created")
    void criticalLogFileCreated() throws IOException {
        Exception error = new RuntimeException("Test error");
        Checkpoint checkpoint = createTestCheckpoint();

        errorHandler.handleError("test", error, checkpoint, null);

        Path errorDir = tempDir.resolve("errors");
        String fileName = "critical_log_" + LocalDate.now() + ".log";
        Path criticalLog = errorDir.resolve(fileName);

        assertTrue(criticalLog.toFile().exists());
        String content = Files.readString(criticalLog);
        assertTrue(content.contains("APPLICATION STOPPED"));
    }

    // Helper method

    private Checkpoint createTestCheckpoint() {
        return new Checkpoint(
            "EVENT_HUBS",
            "test-hub",
            "partition-0",
            100,
            Instant.now(),
            Instant.now()
        );
    }
}