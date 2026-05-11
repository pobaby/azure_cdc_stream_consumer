package com.example.cdc.output;

/**
 * Exception thrown when output operation fails.
 */
public class OutputException extends Exception {

    public OutputException(String message) {
        super(message);
    }

    public OutputException(String message, Throwable cause) {
        super(message, cause);
    }
}