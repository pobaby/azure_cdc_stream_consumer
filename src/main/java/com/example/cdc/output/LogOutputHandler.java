package com.example.cdc.output;

import com.example.cdc.config.OutputConfig;
import com.example.cdc.parser.ChangeEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Log output handler for debugging.
 * Outputs change events to logger instead of file.
 */
public class LogOutputHandler implements OutputHandler {

    private static final Logger log = LoggerFactory.getLogger(LogOutputHandler.class);

    private OutputFormatStrategy formatStrategy;

    @Override
    public void initialize(OutputConfig config) throws OutputException {
        // Use JSON format for logging
        this.formatStrategy = new SimplifiedJsonFormatStrategy();
        log.info("LogOutputHandler initialized");
    }

    @Override
    public void output(ChangeEvent event) throws OutputException {
        if (event == null) {
            return;
        }

        try {
            byte[] serialized = formatStrategy.serialize(event);
            String json = new String(serialized, StandardCharsets.UTF_8);
            log.info("ChangeEvent: {}", json);
        } catch (OutputException e) {
            log.error("Failed to serialize event for logging", e);
            throw e;
        }
    }

    @Override
    public void outputBatch(List<ChangeEvent> events) throws OutputException {
        if (events == null || events.isEmpty()) {
            return;
        }

        for (ChangeEvent event : events) {
            output(event);
        }
    }

    @Override
    public void close() {
        log.info("LogOutputHandler closed");
    }
}