package com.example.cdc.output;

import com.example.cdc.config.OutputConfig;
import com.example.cdc.parser.ChangeEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * File output handler.
 * Writes change events to files using configurable format strategy.
 */
public class FileOutputHandler implements OutputHandler {

    private static final Logger log = LoggerFactory.getLogger(FileOutputHandler.class);

    private Path outputPath;
    private OutputFormatStrategy formatStrategy;
    private String currentFileName;
    private LocalDate currentDate;

    /**
     * Registry of available format strategies.
     */
    private static final Map<String, OutputFormatStrategy> FORMAT_STRATEGIES = new HashMap<>();

    static {
        FORMAT_STRATEGIES.put("json", new SimplifiedJsonFormatStrategy());
        FORMAT_STRATEGIES.put("avro", new AvroFormatStrategy());
    }

    @Override
    public void initialize(OutputConfig config) throws OutputException {
        if (config == null) {
            throw new OutputException("Output configuration is null");
        }

        // Get output path
        String pathStr = config.getOutputPath();
        if (pathStr == null || pathStr.isEmpty()) {
            pathStr = "./output";
        }
        this.outputPath = Paths.get(pathStr);

        // Get format strategy
        String format = config.getFormat();
        if (format == null || format.isEmpty()) {
            format = "json";
        }

        this.formatStrategy = FORMAT_STRATEGIES.get(format.toLowerCase());
        if (formatStrategy == null) {
            throw new OutputException("Unsupported format: " + format);
        }

        // Create output directory if not exists
        try {
            if (!outputPath.toFile().exists()) {
                Files.createDirectories(outputPath);
                log.info("Created output directory: {}", outputPath);
            }
        } catch (IOException e) {
            throw new OutputException("Failed to create output directory", e);
        }

        // Initialize current file
        updateCurrentFile();

        log.info("FileOutputHandler initialized: path={}, format={}", outputPath, format);
    }

    @Override
    public void output(ChangeEvent event) throws OutputException {
        if (event == null) {
            throw new OutputException("Event is null");
        }

        try {
            // Check if we need to switch to a new file (daily rotation)
            LocalDate today = LocalDate.now();
            if (!today.equals(currentDate)) {
                currentDate = today;
                updateCurrentFile();
            }

            byte[] serialized = formatStrategy.serialize(event);

            // Write to file based on format type
            Path filePath = outputPath.resolve(currentFileName);

            if (formatStrategy.getFormatName().equals("json")) {
                // JSON: Write as text with newline
                String jsonLine = new String(serialized, StandardCharsets.UTF_8) + "\n";
                Files.writeString(filePath, jsonLine, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } else {
                // Avro: Write binary
                Files.write(filePath, serialized, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            }

            log.debug("Written event to file: eventId={}, file={}", event.getEventId(), filePath);

        } catch (IOException e) {
            throw new OutputException("Failed to write event to file", e);
        }
    }

    @Override
    public void outputBatch(List<ChangeEvent> events) throws OutputException {
        if (events == null || events.isEmpty()) {
            return;  // Nothing to output
        }

        try {
            // Check for daily rotation
            LocalDate today = LocalDate.now();
            if (!today.equals(currentDate)) {
                currentDate = today;
                updateCurrentFile();
            }

            byte[] serialized = formatStrategy.serializeBatch(events);
            Path filePath = outputPath.resolve(currentFileName);

            if (formatStrategy.getFormatName().equals("json")) {
                // JSON: Write as text lines
                String jsonLines = new String(serialized, StandardCharsets.UTF_8);
                Files.writeString(filePath, jsonLines, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } else {
                // Avro: Write binary batch
                Files.write(filePath, serialized, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            }

            log.debug("Written {} events to file: {}", events.size(), filePath);

        } catch (IOException e) {
            throw new OutputException("Failed to write batch to file", e);
        }
    }

    @Override
    public void close() {
        log.info("FileOutputHandler closed");
    }

    /**
     * Update current file name based on date and format.
     */
    private void updateCurrentFile() {
        currentDate = LocalDate.now();
        currentFileName = "cdc_changes_" + currentDate + formatStrategy.getFileExtension();
        log.debug("Current output file: {}", currentFileName);
    }

    /**
     * Register a custom format strategy.
     *
     * @param name format name
     * @param strategy format strategy implementation
     */
    public static void registerFormatStrategy(String name, OutputFormatStrategy strategy) {
        FORMAT_STRATEGIES.put(name.toLowerCase(), strategy);
    }

    /**
     * Get available format names.
     */
    public static List<String> getAvailableFormats() {
        return List.copyOf(FORMAT_STRATEGIES.keySet());
    }
}