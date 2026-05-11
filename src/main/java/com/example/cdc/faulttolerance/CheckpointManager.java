package com.example.cdc.faulttolerance;

import com.google.gson.FieldNamingPolicy;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;

/**
 * Manages checkpoints for resume-from-breakpoint functionality.
 * Saves and loads checkpoint state from disk.
 */
public class CheckpointManager {

    private static final Logger log = LoggerFactory.getLogger(CheckpointManager.class);
    private static final String CHECKPOINT_FILE = "checkpoint.json";
    private static final String LAST_SUCCESSFUL_CHECKPOINT_FILE = "last_successful_checkpoint.json";

    private final Path checkpointPath;
    private final Gson gson;

    private Checkpoint currentCheckpoint;

    public CheckpointManager(Path checkpointPath) {
        this.checkpointPath = checkpointPath;
        this.gson = new GsonBuilder()
            .setFieldNamingPolicy(FieldNamingPolicy.LOWER_CASE_WITH_UNDERSCORES)
            .registerTypeAdapter(Instant.class, new com.example.cdc.parser.InstantAdapter())
            .create();

        // Ensure directory exists
        if (!checkpointPath.toFile().exists()) {
            checkpointPath.toFile().mkdirs();
        }

        loadCheckpoint();
    }

    /**
     * Load saved checkpoint from disk.
     */
    private void loadCheckpoint() {
        Path file = checkpointPath.resolve(CHECKPOINT_FILE);
        if (file.toFile().exists()) {
            try {
                String content = Files.readString(file);
                currentCheckpoint = gson.fromJson(content, Checkpoint.class);
                log.info("Loaded checkpoint: {}", currentCheckpoint);
            } catch (IOException e) {
                log.warn("Failed to load checkpoint, starting from beginning: {}", e.getMessage());
                currentCheckpoint = null;
            }
        }
    }

    /**
     * Get the current checkpoint.
     *
     * @return current checkpoint, or null if none saved
     */
    public Checkpoint getCurrentCheckpoint() {
        return currentCheckpoint;
    }

    /**
     * Check if there is a saved checkpoint to resume from.
     */
    public boolean hasCheckpoint() {
        return currentCheckpoint != null && currentCheckpoint.isValid();
    }

    /**
     * Save checkpoint to disk.
     *
     * @param checkpoint checkpoint to save
     * @throws CheckpointException if save fails
     */
    public void saveCheckpoint(Checkpoint checkpoint) throws CheckpointException {
        this.currentCheckpoint = checkpoint;

        try {
            Path file = checkpointPath.resolve(CHECKPOINT_FILE);
            String content = gson.toJson(checkpoint);
            Files.writeString(file, content);
            log.debug("Saved checkpoint: {}", checkpoint);
        } catch (IOException e) {
            throw new CheckpointException("Failed to save checkpoint", e);
        }
    }

    /**
     * Periodically save checkpoint asynchronously.
     * Non-blocking call to avoid impacting consumption throughput.
     *
     * @param checkpoint checkpoint to save
     */
    public void periodicSave(Checkpoint checkpoint) {
        CompletableFuture.runAsync(() -> {
            try {
                saveCheckpoint(checkpoint);
            } catch (CheckpointException e) {
                log.error("Failed to save checkpoint periodically", e);
            }
        });
    }

    /**
     * Save the last successful checkpoint before stopping.
     * Used for error recovery.
     *
     * @param checkpoint last successful checkpoint
     */
    public void saveLastSuccessfulCheckpoint(Checkpoint checkpoint) {
        try {
            Path file = checkpointPath.resolve(LAST_SUCCESSFUL_CHECKPOINT_FILE);
            String content = gson.toJson(checkpoint);
            Files.writeString(file, content);
            log.info("Saved last successful checkpoint for recovery");
        } catch (IOException e) {
            log.error("Failed to save last successful checkpoint", e);
        }
    }

    /**
     * Load the last successful checkpoint for recovery.
     *
     * @return last successful checkpoint, or null
     */
    public Checkpoint loadLastSuccessfulCheckpoint() {
        Path file = checkpointPath.resolve(LAST_SUCCESSFUL_CHECKPOINT_FILE);
        if (file.toFile().exists()) {
            try {
                String content = Files.readString(file);
                return gson.fromJson(content, Checkpoint.class);
            } catch (IOException e) {
                log.warn("Failed to load last successful checkpoint: {}", e.getMessage());
                return null;
            }
        }
        return null;
    }

    /**
     * Clear saved checkpoint (for fresh start).
     */
    public void clearCheckpoint() {
        currentCheckpoint = null;
        try {
            Path file = checkpointPath.resolve(CHECKPOINT_FILE);
            if (file.toFile().exists()) {
                Files.delete(file);
            }
        } catch (IOException e) {
            log.warn("Failed to clear checkpoint file: {}", e.getMessage());
        }
    }
}