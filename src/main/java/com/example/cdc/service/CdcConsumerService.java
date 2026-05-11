package com.example.cdc.service;

import com.example.cdc.config.CesStreamConfig;
import com.example.cdc.config.MessageSystemConfig;
import com.example.cdc.config.MessageSystemType;
import com.example.cdc.config.OutputConfig;
import com.example.cdc.config.OutputType;
import com.example.cdc.connector.ConnectorException;
import com.example.cdc.connector.KafkaConnector;
import com.example.cdc.connector.Message;
import com.example.cdc.connector.MessageListener;
import com.example.cdc.connector.MockEventHubsConnector;
import com.example.cdc.connector.MockKafkaConnector;
import com.example.cdc.connector.SourceConnector;
import com.example.cdc.faulttolerance.Checkpoint;
import com.example.cdc.faulttolerance.CheckpointException;
import com.example.cdc.faulttolerance.CheckpointManager;
import com.example.cdc.faulttolerance.ErrorHandler;
import com.example.cdc.output.FileOutputHandler;
import com.example.cdc.output.LogOutputHandler;
import com.example.cdc.output.OutputHandler;
import com.example.cdc.output.OutputException;
import com.example.cdc.parser.ChangeEvent;
import com.example.cdc.parser.CloudEventMessage;
import com.example.cdc.parser.CloudEventParser;
import com.example.cdc.parser.ParseException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Paths;

/**
 * Main CDC consumer service.
 * Orchestrates the consumption, parsing, and output of change events.
 */
public class CdcConsumerService implements MessageListener {

    private static final Logger log = LoggerFactory.getLogger(CdcConsumerService.class);

    private final CesStreamConfig config;
    private final SourceConnector connector;
    private final CloudEventParser parser;
    private final OutputHandler outputHandler;
    private final CheckpointManager checkpointManager;
    private final ErrorHandler errorHandler;

    private volatile boolean running = false;
    private long processedCount = 0;

    public CdcConsumerService(CesStreamConfig config) throws ConnectorException {
        this.config = config;
        this.connector = createConnector(config.getMessageSystem());
        this.parser = new CloudEventParser();
        this.outputHandler = createOutputHandler(config.getOutput());
        this.checkpointManager = new CheckpointManager(Paths.get(config.getOutput().getOutputPath()));
        this.errorHandler = new ErrorHandler(Paths.get(config.getOutput().getOutputPath()));
    }

    /**
     * Create appropriate connector based on message system type.
     */
    private SourceConnector createConnector(MessageSystemConfig msgConfig) throws ConnectorException {
        if (msgConfig.getType() == MessageSystemType.EVENT_HUBS) {
            // In production, use EventHubsConnector
            // For now, use mock for testing
            MockEventHubsConnector mockConnector = new MockEventHubsConnector();
            mockConnector.initialize(msgConfig);
            return mockConnector;
        } else if (msgConfig.getType() == MessageSystemType.KAFKA) {
            // In production, use KafkaConnector
            MockKafkaConnector mockConnector = new MockKafkaConnector();
            mockConnector.initialize(msgConfig);
            return mockConnector;
        } else {
            throw new ConnectorException("Unsupported message system type: " + msgConfig.getType());
        }
    }

    /**
     * Create output handler based on configuration type.
     */
    private OutputHandler createOutputHandler(OutputConfig outputConfig) {
        OutputHandler handler;
        OutputType type = outputConfig.getType();

        if (type == OutputType.FILE) {
            handler = new FileOutputHandler();
        } else if (type == OutputType.LOG) {
            handler = new LogOutputHandler();
        } else {
            throw new RuntimeException("Unsupported output type: " + type);
        }

        try {
            handler.initialize(outputConfig);
        } catch (OutputException e) {
            log.error("Failed to initialize output handler: {}", e.getMessage());
            throw new RuntimeException("Output handler initialization failed", e);
        }
        return handler;
    }

    /**
     * Start the consumer service.
     */
    public void start() {
        running = true;

        // Check for saved checkpoint
        Checkpoint savedCheckpoint = checkpointManager.getCurrentCheckpoint();
        if (savedCheckpoint != null && savedCheckpoint.isValid()) {
            log.info("Resuming from checkpoint: {}", savedCheckpoint);
            try {
                connector.seekToCheckpoint(savedCheckpoint);
            } catch (ConnectorException e) {
                log.warn("Failed to seek to checkpoint, starting from beginning: {}", e.getMessage());
            }
        }

        // Start consuming messages
        try {
            connector.startConsuming(this);
            log.info("CDC Consumer Service started");
        } catch (ConnectorException e) {
            log.error("Failed to start consumption: {}", e.getMessage());
            running = false;
        }
    }

    /**
     * Stop the consumer service.
     */
    public void stop() {
        running = false;

        // Stop connector
        connector.stopConsuming();

        // Save final checkpoint
        Checkpoint finalCheckpoint = connector.getCurrentCheckpoint();
        if (finalCheckpoint != null) {
            try {
                checkpointManager.saveCheckpoint(finalCheckpoint);
                log.info("Saved final checkpoint: {}", finalCheckpoint);
            } catch (CheckpointException e) {
                log.error("Failed to save final checkpoint: {}", e.getMessage());
            }
        }

        // Close resources
        connector.close();
        outputHandler.close();

        log.info("CDC Consumer Service stopped. Processed {} events", processedCount);
    }

    /**
     * Check if service is running.
     */
    public boolean isRunning() {
        return running;
    }

    /**
     * Get processed event count.
     */
    public long getProcessedCount() {
        return processedCount;
    }

    // MessageListener implementation

    @Override
    public void onMessage(Message message) {
        if (!running) {
            return;
        }

        try {
            // Parse CloudEvents message
            CloudEventMessage cloudEvent = parser.parse(message.getRawContent());
            if (cloudEvent == null) {
                // Split message not yet assembled
                return;
            }

            // Convert to ChangeEvent
            ChangeEvent changeEvent = parser.convertToChangeEvent(cloudEvent);

            // Output the event
            outputHandler.output(changeEvent);
            processedCount++;

            // Update checkpoint periodically
            Checkpoint checkpoint = message.toCheckpoint(connector.getSourceType(), connector.getSourceName());
            checkpointManager.periodicSave(checkpoint);

            log.debug("Processed event: {}", changeEvent.getEventId());

        } catch (ParseException e) {
            log.error("Failed to parse message: {}", e.getMessage());
            handleUnrecoverableError(message, e);
        } catch (OutputException e) {
            log.error("Failed to output event: {}", e.getMessage());
            handleUnrecoverableError(message, e);
        }
    }

    @Override
    public void onError(Exception error) {
        log.error("Error from connector: {}", error.getMessage());
        // Delegate to error handler
    }

    /**
     * Handle unrecoverable error by stopping the application.
     */
    private void handleUnrecoverableError(Message message, Exception error) {
        Checkpoint lastCheckpoint = connector.getCurrentCheckpoint();
        boolean shouldContinue = errorHandler.handleError(
            message.getRawContent(),
            error,
            lastCheckpoint,
            v -> stop()
        );

        if (!shouldContinue) {
            running = false;
        }
    }
}