package com.example.cdc.parser;

/**
 * Exception thrown when parsing CloudEvents message fails.
 */
public class ParseException extends Exception {

    public ParseException(String message) {
        super(message);
    }

    public ParseException(String message, Throwable cause) {
        super(message, cause);
    }
}