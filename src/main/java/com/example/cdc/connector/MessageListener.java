package com.example.cdc.connector;

/**
 * Listener interface for receiving messages from source connectors.
 */
public interface MessageListener {

    /**
     * Called when a new message is received.
     *
     * @param message the received message
     */
    void onMessage(Message message);

    /**
     * Called when an error occurs during message consumption.
     *
     * @param error the error that occurred
     */
    void onError(Exception error);
}