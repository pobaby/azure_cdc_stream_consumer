package com.example.cdc.faulttolerance;

/**
 * Exception thrown during checkpoint operations.
 */
public class CheckpointException extends Exception {

    private static final long serialVersionUID = 1L;

    public CheckpointException(String message) {
        super(message);
    }

    public CheckpointException(String message, Throwable cause) {
        super(message, cause);
    }
}