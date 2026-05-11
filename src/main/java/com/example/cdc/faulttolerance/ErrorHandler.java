package com.example.cdc.faulttolerance;

import com.example.cdc.parser.CloudEventParser;
import com.example.cdc.parser.ParseException;
import com.google.gson.FieldNamingPolicy;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.function.Consumer;

/**
 * Error handler with stop-on-failure strategy.
 * When unrecoverable errors occur, stops application for manual intervention
 * to ensure data consistency.
 */
public class ErrorHandler {

    private static final Logger log = LoggerFactory.getLogger(ErrorHandler.class);

    private final Path errorLogPath;
    private final Path checkpointPath;
    private final CloudEventParser parser;
    private final Gson gson;

    private final int maxRetries = 3;
    private final Duration initialRetryDelay = Duration.ofSeconds(1);
    private final Duration maxRetryDelay = Duration.ofSeconds(30);

    private volatile boolean shouldStop = false;

    public ErrorHandler(Path basePath) {
        this.errorLogPath = basePath.resolve("errors");
        this.checkpointPath = basePath.resolve("checkpoint");
        this.parser = new CloudEventParser();
        this.gson = new GsonBuilder()
            .setFieldNamingPolicy(FieldNamingPolicy.LOWER_CASE_WITH_UNDERSCORES)
            .registerTypeAdapter(Instant.class, new com.example.cdc.parser.InstantAdapter())
            .create();

        // Ensure directories exist
        errorLogPath.toFile().mkdirs();
        checkpointPath.toFile().mkdirs();
    }

    /**
     * Handle an error that occurred during message processing.
     *
     * @param rawMessage the raw message that caused the error
     * @param error      the exception that was thrown
     * @param checkpoint the last successful checkpoint
     * @param stopAction action to call when application should stop
     * @return true if processing should continue, false if application should stop
     */
    public boolean handleError(String rawMessage, Exception error,
                               Checkpoint checkpoint, Consumer<Void> stopAction) {
        // 1. Log detailed error information
        logError(rawMessage, error, checkpoint);

        // 2. Determine if error is retryable
        if (isRetryable(error)) {
            boolean retrySuccess = retryWithBackoff(rawMessage);
            if (retrySuccess) {
                log.info("Retry succeeded, continuing processing");
                return true;
            }
        }

        // 3. Cannot recover - stop application
        stopApplication(rawMessage, error, checkpoint, stopAction);
        return false;
    }

    /**
     * Check if an error is retryable.
     * Transient errors (network, timeout) can be retried.
     * Parsing errors, data corruption errors cannot be retried.
     */
    private boolean isRetryable(Exception error) {
        // Parsing errors are not retryable
        if (error instanceof ParseException) {
            return false;
        }

        // Check for transient error patterns
        String message = error.getMessage();
        if (message == null) {
            return false;
        }

        // Network/timeout related errors can be retried
        return message.contains("timeout") ||
               message.contains("connection") ||
               message.contains("network") ||
               message.contains("temporarily");
    }

    /**
     * Attempt retry with exponential backoff.
     */
    private boolean retryWithBackoff(String rawMessage) {
        for (int i = 0; i < maxRetries; i++) {
            Duration delay = calculateRetryDelay(i);
            try {
                Thread.sleep(delay.toMillis());
                // Attempt to parse message again
                parser.parse(rawMessage);
                return true;  // Retry succeeded
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            } catch (Exception e) {
                log.warn("Retry {} failed: {}", i + 1, e.getMessage());
            }
        }
        return false;  // All retries failed
    }

    /**
     * Calculate exponential backoff delay.
     */
    private Duration calculateRetryDelay(int retryCount) {
        long delaySeconds = (long) Math.min(
            initialRetryDelay.getSeconds() * Math.pow(2, retryCount),
            maxRetryDelay.getSeconds()
        );
        return Duration.ofSeconds(delaySeconds);
    }

    /**
     * Log error details to file for manual recovery.
     */
    private void logError(String rawMessage, Exception error, Checkpoint checkpoint) {
        ErrorLogEntry entry = new ErrorLogEntry(
            Instant.now(),
            error.getClass().getSimpleName(),
            error.getMessage(),
            rawMessage,
            checkpoint,
            "Application stopped for manual intervention"
        );

        String fileName = "critical_errors_" + LocalDate.now() + ".json";
        try {
            String content = gson.toJson(entry) + "\n";
            Files.writeString(errorLogPath.resolve(fileName), content,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            log.error("Failed to write error log", e);
        }
    }

    /**
     * Stop the application for manual intervention.
     */
    private void stopApplication(String rawMessage, Exception error,
                                 Checkpoint checkpoint, Consumer<Void> stopAction) {
        shouldStop = true;

        // 1. Save last successful checkpoint for recovery
        saveLastCheckpoint(checkpoint);

        // 2. Save failed message for analysis
        saveFailedMessage(rawMessage);

        // 3. Log critical information
        logCritical("APPLICATION STOPPED due to unrecoverable error");
        logCritical("Error: " + error.getClass().getSimpleName() + " - " + error.getMessage());
        logCritical("Last checkpoint: " + checkpoint);
        logCritical("Failed message saved to: " + errorLogPath);
        logCritical("Please resolve the issue and restart the application");

        // 4. Trigger application stop
        if (stopAction != null) {
            stopAction.accept(null);
        }
    }

    /**
     * Save the last successful checkpoint.
     */
    private void saveLastCheckpoint(Checkpoint checkpoint) {
        if (checkpoint == null) {
            return;
        }
        try {
            String fileName = "last_successful_checkpoint.json";
            Files.writeString(checkpointPath.resolve(fileName), gson.toJson(checkpoint));
        } catch (IOException e) {
            log.error("Failed to save last checkpoint", e);
        }
    }

    /**
     * Save failed message for manual analysis.
     */
    private void saveFailedMessage(String rawMessage) {
        try {
            String fileName = "failed_message_" + Instant.now().toEpochMilli() + ".json";
            Files.writeString(errorLogPath.resolve(fileName), rawMessage);
        } catch (IOException e) {
            log.error("Failed to save failed message", e);
        }
    }

    /**
     * Log critical message to both log file and console.
     */
    private void logCritical(String message) {
        log.error("CRITICAL: {}", message);
        System.err.println("CRITICAL: " + message);

        try {
            String fileName = "critical_log_" + LocalDate.now() + ".log";
            String logLine = "[" + Instant.now() + "] " + message + "\n";
            Files.writeString(errorLogPath.resolve(fileName), logLine,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            // Last resort - already logged to console
        }
    }

    /**
     * Check if application should stop.
     */
    public boolean shouldStopApplication() {
        return shouldStop;
    }

    /**
     * Reset stop flag (for testing or manual restart).
     */
    public void reset() {
        shouldStop = false;
    }

    /**
     * Error log entry for serialization.
     */
    private static class ErrorLogEntry {
        private final Instant timestamp;
        private final String errorType;
        private final String errorMessage;
        private final String rawMessage;
        private final Checkpoint lastCheckpoint;
        private final String action;

        public ErrorLogEntry(Instant timestamp, String errorType, String errorMessage,
                             String rawMessage, Checkpoint lastCheckpoint, String action) {
            this.timestamp = timestamp;
            this.errorType = errorType;
            this.errorMessage = errorMessage;
            this.rawMessage = rawMessage;
            this.lastCheckpoint = lastCheckpoint;
            this.action = action;
        }
    }
}