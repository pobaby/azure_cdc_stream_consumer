package com.example.cdc.parser;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for SplitAssembler.
 * Tests the segment caching and assembly logic.
 */
class SplitAssemblerTest {

    private SplitAssembler assembler;

    @BeforeEach
    void setUp() {
        assembler = new SplitAssembler(Duration.ofMinutes(5));
    }

    @Test
    @DisplayName("Return message directly if not split")
    void returnDirectlyIfNotSplit() {
        // Non-split message: segmentindex=0, finalsegment=true
        CloudEventMessage message = createNonSplitMessage("logical-1");

        CloudEventMessage result = assembler.assemble(message);

        assertNotNull(result);
        assertEquals("logical-1", result.getLogicalid());
        assertEquals(0, assembler.getPendingCount());
    }

    @Test
    @DisplayName("Return null if first segment received but incomplete")
    void returnNullIfFirstSegmentIncomplete() {
        // First segment of split message
        CloudEventMessage segment1 = createSplitSegment("logical-2", 0, false);

        CloudEventMessage result = assembler.assemble(segment1);

        assertNull(result);
        assertEquals(1, assembler.getPendingCount());
    }

    @Test
    @DisplayName("Return null if middle segment received but incomplete")
    void returnNullIfMiddleSegmentIncomplete() {
        String logicalId = "logical-3";

        CloudEventMessage segment0 = createSplitSegment(logicalId, 0, false);
        CloudEventMessage segment1 = createSplitSegment(logicalId, 1, false);

        assembler.assemble(segment0);
        CloudEventMessage result = assembler.assemble(segment1);

        assertNull(result);
        assertEquals(2, assembler.getTotalPendingSegments());
    }

    @Test
    @DisplayName("Assemble complete message when all segments received in order")
    void assembleCompleteWhenAllSegmentsReceived() {
        String logicalId = "logical-4";

        // Create split message with 3 segments (finalsegment has segmentindex=2)
        CloudEventMessage segment0 = createSplitSegment(logicalId, 0, false);
        CloudEventMessage segment1 = createSplitSegment(logicalId, 1, false);
        CloudEventMessage segment2 = createSplitSegment(logicalId, 2, true);

        // Add segments in order
        assembler.assemble(segment0);
        assembler.assemble(segment1);

        assertEquals(1, assembler.getPendingCount());
        assertEquals(2, assembler.getTotalPendingSegments());

        // Final segment should trigger assembly
        CloudEventMessage result = assembler.assemble(segment2);

        assertNotNull(result);
        assertEquals(logicalId, result.getLogicalid());
        assertEquals(0, assembler.getPendingCount());
    }

    @Test
    @DisplayName("Assemble complete message when segments received out of order")
    void assembleCompleteWhenOutOfOrder() {
        String logicalId = "logical-5";

        CloudEventMessage segment0 = createSplitSegment(logicalId, 0, false);
        CloudEventMessage segment1 = createSplitSegment(logicalId, 1, false);
        CloudEventMessage segment2 = createSplitSegment(logicalId, 2, true);

        // Add in reverse order
        assembler.assemble(segment2);
        assembler.assemble(segment0);
        CloudEventMessage result = assembler.assemble(segment1);

        assertNotNull(result);
        assertEquals(0, assembler.getPendingCount());
    }

    @Test
    @DisplayName("Handle multiple split messages concurrently")
    void handleMultipleSplitMessages() {
        String logicalId1 = "logical-a";
        String logicalId2 = "logical-b";

        CloudEventMessage seg0A = createSplitSegment(logicalId1, 0, false);
        CloudEventMessage seg1A = createSplitSegment(logicalId1, 1, true);
        CloudEventMessage seg0B = createSplitSegment(logicalId2, 0, false);
        CloudEventMessage seg1B = createSplitSegment(logicalId2, 1, true);

        assembler.assemble(seg0A);
        assembler.assemble(seg0B);

        assertEquals(2, assembler.getPendingCount());

        assembler.assemble(seg1A);
        assembler.assemble(seg1B);

        assertEquals(0, assembler.getPendingCount());
    }

    @Test
    @DisplayName("Cleanup expired segments")
    void cleanupExpiredSegments() {
        assembler = new SplitAssembler(Duration.ofMillis(100));

        CloudEventMessage oldMessage = createSplitSegmentWithTime(
            "expired-logical", 0, false,
            Instant.now().minusSeconds(10));

        assembler.assemble(oldMessage);
        assertEquals(1, assembler.getPendingCount());

        assembler.cleanupExpiredSegments();

        assertEquals(0, assembler.getPendingCount());
    }

    @Test
    @DisplayName("Not cleanup non-expired segments")
    void notCleanupNonExpiredSegments() {
        assembler = new SplitAssembler(Duration.ofMinutes(5));

        CloudEventMessage recentMessage = createSplitSegment("recent-logical", 0, false);

        assembler.assemble(recentMessage);
        assertEquals(1, assembler.getPendingCount());

        assembler.cleanupExpiredSegments();

        assertEquals(1, assembler.getPendingCount());
    }

    /**
     * Create a non-split complete message.
     */
    private CloudEventMessage createNonSplitMessage(String logicalId) {
        CloudEventMessage message = new CloudEventMessage();
        message.setId(logicalId);
        message.setLogicalid(logicalId);
        message.setSegmentindex(0);
        message.setFinalsegment(true);
        message.setOperation(OperationType.INS);
        message.setTime(Instant.now());
        return message;
    }

    /**
     * Create a split segment message.
     */
    private CloudEventMessage createSplitSegment(String logicalId, int segmentIndex, boolean finalSegment) {
        CloudEventMessage message = new CloudEventMessage();
        message.setId(logicalId + "-" + segmentIndex);
        message.setLogicalid(logicalId);
        message.setSegmentindex(segmentIndex);
        message.setFinalsegment(finalSegment);
        message.setOperation(OperationType.INS);
        message.setTime(Instant.now());
        return message;
    }

    /**
     * Create a split segment message with custom timestamp.
     */
    private CloudEventMessage createSplitSegmentWithTime(String logicalId, int segmentIndex,
                                                           boolean finalSegment, Instant time) {
        CloudEventMessage message = createSplitSegment(logicalId, segmentIndex, finalSegment);
        message.setTime(time);
        return message;
    }
}