package com.example.cdc.parallel;

import com.example.cdc.parser.ChangeEvent;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Shared output queue for parallel consumption.
 * Workers put parsed events into this queue, and BatchOutputWriter drains them for writing.
 */
public class SharedOutputQueue {

    private final BlockingQueue<ChangeEvent> queue;
    private final int capacity;

    public SharedOutputQueue(int capacity) {
        this.capacity = capacity;
        this.queue = new LinkedBlockingQueue<>(capacity);
    }

    /**
     * Put an event into the queue.
     * Blocks if queue is full.
     *
     * @param event the change event to put
     * @throws InterruptedException if interrupted while waiting
     */
    public void put(ChangeEvent event) throws InterruptedException {
        queue.put(event);
    }

    /**
     * Poll for an event with timeout.
     *
     * @param timeout timeout duration in milliseconds
     * @return the event, or null if timeout elapsed
     * @throws InterruptedException if interrupted while waiting
     */
    public ChangeEvent poll(long timeout) throws InterruptedException {
        return queue.poll(timeout, TimeUnit.MILLISECONDS);
    }

    /**
     * Drain a batch of events from the queue.
     *
     * @param maxBatchSize maximum number of events to drain
     * @return list of events drained
     */
    public List<ChangeEvent> drainBatch(int maxBatchSize) {
        List<ChangeEvent> batch = new ArrayList<>(maxBatchSize);
        queue.drainTo(batch, maxBatchSize);
        return batch;
    }

    /**
     * Get current queue size.
     *
     * @return number of events in queue
     */
    public int size() {
        return queue.size();
    }

    /**
     * Check if queue is empty.
     *
     * @return true if queue has no events
     */
    public boolean isEmpty() {
        return queue.isEmpty();
    }

    /**
     * Check if queue is full.
     *
     * @return true if queue has reached capacity
     */
    public boolean isFull() {
        return queue.remainingCapacity() == 0;
    }

    /**
     * Get remaining capacity.
     *
     * @return number of additional events queue can hold
     */
    public int remainingCapacity() {
        return queue.remainingCapacity();
    }

    /**
     * Clear the queue.
     */
    public void clear() {
        queue.clear();
    }
}