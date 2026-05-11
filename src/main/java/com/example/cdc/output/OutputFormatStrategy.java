package com.example.cdc.output;

import com.example.cdc.parser.ChangeEvent;

import java.util.List;

/**
 * Output format strategy interface.
 * Supports different serialization formats for change events.
 * Uses Strategy pattern for extensibility.
 */
public interface OutputFormatStrategy {

    /**
     * Serialize a single change event.
     *
     * @param event change event to serialize
     * @return serialized bytes
     * @throws OutputException if serialization fails
     */
    byte[] serialize(ChangeEvent event) throws OutputException;

    /**
     * Serialize a batch of change events.
     *
     * @param events list of change events to serialize
     * @return serialized bytes
     * @throws OutputException if serialization fails
     */
    byte[] serializeBatch(List<ChangeEvent> events) throws OutputException;

    /**
     * Get the format name for configuration.
     *
     * @return format name (e.g., "json", "avro")
     */
    String getFormatName();

    /**
     * Get the file extension for this format.
     *
     * @return file extension (e.g., ".json", ".avro")
     */
    String getFileExtension();
}