package com.example.cdc.output;

import com.example.cdc.config.OutputConfig;
import com.example.cdc.parser.ChangeEvent;

import java.util.List;

/**
 * Output handler interface.
 * Supports different output destinations: file, queue, log.
 */
public interface OutputHandler {

    /**
     * Output a single change event.
     *
     * @param event change event to output
     * @throws OutputException if output fails
     */
    void output(ChangeEvent event) throws OutputException;

    /**
     * Output a batch of change events.
     *
     * @param events list of change events to output
     * @throws OutputException if output fails
     */
    void outputBatch(List<ChangeEvent> events) throws OutputException;

    /**
     * Initialize the output handler with configuration.
     *
     * @param config output configuration
     * @throws OutputException if initialization fails
     */
    void initialize(OutputConfig config) throws OutputException;

    /**
     * Close the output handler and release resources.
     */
    void close();
}