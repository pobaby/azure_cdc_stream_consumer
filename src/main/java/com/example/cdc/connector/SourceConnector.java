package com.example.cdc.connector;

import com.example.cdc.config.MessageSystemConfig;
import com.example.cdc.faulttolerance.Checkpoint;

import java.util.List;

/**
 * Interface for source connectors (Event Hubs or Kafka).
 * Implementations handle connecting to and consuming from message sources.
 */
public interface SourceConnector {

    /**
     * Initialize the connector with the given configuration.
     *
     * @param config message system configuration
     * @throws ConnectorException if initialization fails
     */
    void initialize(MessageSystemConfig config) throws ConnectorException;

    /**
     * Start consuming messages from the source.
     *
     * @param listener message listener to receive messages
     * @throws ConnectorException if consumption fails to start
     */
    void startConsuming(MessageListener listener) throws ConnectorException;

    /**
     * Stop consuming messages.
     */
    void stopConsuming();

    /**
     * Get the current checkpoint (position in the stream).
     *
     * @return current checkpoint, or null if not started
     */
    Checkpoint getCurrentCheckpoint();

    /**
     * Resume consumption from a specific checkpoint.
     *
     * @param checkpoint the checkpoint to resume from
     * @throws ConnectorException if seek fails
     */
    void seekToCheckpoint(Checkpoint checkpoint) throws ConnectorException;

    /**
     * Commit the current checkpoint position.
     *
     * @param checkpoint checkpoint to commit
     */
    void commitCheckpoint(Checkpoint checkpoint);

    /**
     * Get list of partition IDs for this source.
     *
     * @return list of partition IDs
     */
    List<String> getPartitions();

    /**
     * Get the source type name (EVENT_HUBS or KAFKA).
     *
     * @return source type
     */
    String getSourceType();

    /**
     * Get the source name (Event Hub name or topic).
     *
     * @return source name
     */
    String getSourceName();

    /**
     * Close the connector and release resources.
     */
    void close();
}