package com.example.cdc.parser;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Assembler for split CloudEvents messages.
 * CES may split large messages into multiple segments.
 * Uses logicalid to identify segments belonging to the same logical message.
 */
public class SplitAssembler {

    private static final Logger log = LoggerFactory.getLogger(SplitAssembler.class);

    /**
     * Cache for pending message segments.
     * Key: logicalid, Value: list of segments
     */
    private final Map<String, List<CloudEventMessage>> pendingSegments = new ConcurrentHashMap<>();

    /**
     * Segment expiration time to prevent memory overflow.
     */
    private final Duration segmentExpireTime;

    private final Gson gson = new Gson();

    /**
     * Create assembler with default expiration time (5 minutes).
     */
    public SplitAssembler() {
        this.segmentExpireTime = Duration.ofMinutes(5);
    }

    /**
     * Create assembler with custom expiration time.
     *
     * @param segmentExpireTime time before segments expire
     */
    public SplitAssembler(Duration segmentExpireTime) {
        this.segmentExpireTime = segmentExpireTime;
    }

    /**
     * Assemble split message segments.
     * If message is not split (segmentindex=0, finalsegment=true), return immediately.
     * Otherwise, cache the segment and wait for all segments before returning.
     *
     * @param message single segment message
     * @return complete message if all segments received, null otherwise
     */
    public CloudEventMessage assemble(CloudEventMessage message) {
        String logicalId = message.getLogicalid();

        // Single complete message, no assembly needed
        if (message.isFinalsegment() && message.getSegmentindex() == 0) {
            log.debug("Message is not split, returning directly: logicalid={}", logicalId);
            return message;
        }

        // Cache the segment
        pendingSegments.computeIfAbsent(logicalId, k -> new ArrayList<>()).add(message);
        log.debug("Cached segment: logicalid={}, segment={}, final={}",
            logicalId, message.getSegmentindex(), message.isFinalsegment());

        List<CloudEventMessage> segments = pendingSegments.get(logicalId);

        // Check if we have all segments
        Optional<CloudEventMessage> lastSegment = segments.stream()
            .filter(CloudEventMessage::isFinalsegment)
            .findFirst();

        if (lastSegment.isPresent()) {
            // The finalsegment's segmentindex indicates total count (n-1 based index)
            int expectedCount = lastSegment.get().getSegmentindex() + 1;

            log.debug("Last segment found: expectedCount={}, currentCount={}",
                expectedCount, segments.size());

            if (segments.size() == expectedCount) {
                // All segments received, assemble complete message
                CloudEventMessage assembled = assembleSegments(logicalId, segments);
                pendingSegments.remove(logicalId);
                log.info("Assembled complete message: logicalid={}, segments={}",
                    logicalId, segments.size());
                return assembled;
            }
        }

        // Segments incomplete, return null
        log.debug("Segments incomplete for logicalid={}, waiting for more", logicalId);
        return null;
    }

    /**
     * Assemble all segments into complete message.
     */
    private CloudEventMessage assembleSegments(String logicalId, List<CloudEventMessage> segments) {
        // Sort by segmentindex
        segments.sort(Comparator.comparingInt(CloudEventMessage::getSegmentindex));

        // Merge data fields from all segments
        StringBuilder dataBuilder = new StringBuilder();
        boolean hasData = false;
        for (CloudEventMessage segment : segments) {
            if (segment.getData() != null && segment.getData().getRawDataString() != null) {
                dataBuilder.append(segment.getData().getRawDataString());
                hasData = true;
            }
        }

        // Create assembled message from first segment
        CloudEventMessage assembled = cloneMessage(segments.get(0));
        assembled.setFinalsegment(true);
        assembled.setSegmentindex(0);

        // Parse the merged data only if there is data
        if (hasData) {
            String mergedDataStr = dataBuilder.toString();
            log.debug("Merged data length: {} chars", mergedDataStr.length());

            // Parse the merged data
            ChangeEventData assembledData = parseMergedData(mergedDataStr);
            assembled.setData(assembledData);
        }

        log.info("Assembled complete message: logicalid={}, segments={}", logicalId, segments.size());
        return assembled;
    }

    /**
     * Parse merged data string into ChangeEventData.
     */
    private ChangeEventData parseMergedData(String mergedDataStr) {
        JsonObject dataJson = gson.fromJson(mergedDataStr, JsonObject.class);

        ChangeEventData data = new ChangeEventData();
        data.setRawDataString(mergedDataStr);

        // Parse eventsource
        if (dataJson.has("eventsource")) {
            JsonObject sourceJson = dataJson.getAsJsonObject("eventsource");
            EventSource source = parseEventSource(sourceJson);
            data.setEventsource(source);
        }

        // Parse eventrow
        if (dataJson.has("eventrow")) {
            JsonObject eventrowJson = dataJson.getAsJsonObject("eventrow");
            EventRow row = parseEventRow(eventrowJson);
            data.setEventrow(row);
        }

        return data;
    }

    /**
     * Parse eventsource from merged data.
     */
    private EventSource parseEventSource(JsonObject sourceJson) {
        EventSource source = new EventSource();
        source.setDb(getString(sourceJson, "db"));
        source.setSchema(getString(sourceJson, "schema"));
        source.setTbl(getString(sourceJson, "tbl"));

        if (sourceJson.has("cols")) {
            List<ColumnInfo> cols = gson.fromJson(
                sourceJson.getAsJsonArray("cols"),
                new com.google.gson.reflect.TypeToken<List<ColumnInfo>>(){}.getType());
            source.setCols(cols);
        }

        if (sourceJson.has("pkkey")) {
            List<PrimaryKeyInfo> pkkey = gson.fromJson(
                sourceJson.getAsJsonArray("pkkey"),
                new com.google.gson.reflect.TypeToken<List<PrimaryKeyInfo>>(){}.getType());
            source.setPkkey(pkkey);
        }

        if (sourceJson.has("transaction")) {
            TransactionInfo transaction = gson.fromJson(
                sourceJson.getAsJsonObject("transaction"), TransactionInfo.class);
            source.setTransaction(transaction);
        }

        return source;
    }

    /**
     * Parse eventrow from merged data.
     */
    private EventRow parseEventRow(JsonObject eventrowJson) {
        EventRow row = new EventRow();

        String oldStr = getString(eventrowJson, "old");
        if (oldStr != null && !oldStr.isEmpty()) {
            Map<String, Object> old = gson.fromJson(oldStr,
                new com.google.gson.reflect.TypeToken<Map<String, Object>>(){}.getType());
            row.setOld(old != null ? old : new HashMap<>());
        } else {
            row.setOld(new HashMap<>());
        }

        String currentStr = getString(eventrowJson, "current");
        if (currentStr != null && !currentStr.isEmpty()) {
            Map<String, Object> current = gson.fromJson(currentStr,
                new com.google.gson.reflect.TypeToken<Map<String, Object>>(){}.getType());
            row.setCurrent(current != null ? current : new HashMap<>());
        } else {
            row.setCurrent(new HashMap<>());
        }

        return row;
    }

    /**
     * Clone message to create assembled message.
     */
    private CloudEventMessage cloneMessage(CloudEventMessage original) {
        CloudEventMessage clone = new CloudEventMessage();
        clone.setSpecversion(original.getSpecversion());
        clone.setType(original.getType());
        clone.setSource(original.getSource());
        clone.setId(original.getId());
        clone.setLogicalid(original.getLogicalid());
        clone.setTime(original.getTime());
        clone.setDatacontenttype(original.getDatacontenttype());
        clone.setOperation(original.getOperation());
        return clone;
    }

    /**
     * Clean up expired segments.
     * Should be called periodically to prevent memory overflow.
     */
    public void cleanupExpiredSegments() {
        Instant expirationTime = Instant.now().minus(segmentExpireTime);

        int removed = 0;
        for (Map.Entry<String, List<CloudEventMessage>> entry : pendingSegments.entrySet()) {
            // Check if any segment is expired
            boolean expired = entry.getValue().stream()
                .anyMatch(msg -> msg.getTime() != null && msg.getTime().isBefore(expirationTime));

            if (expired) {
                pendingSegments.remove(entry.getKey());
                removed++;
                log.warn("Removed expired segments for logicalid={}", entry.getKey());
            }
        }

        if (removed > 0) {
            log.info("Cleaned up {} expired segment groups", removed);
        }
    }

    /**
     * Get count of pending segment groups.
     */
    public int getPendingCount() {
        return pendingSegments.size();
    }

    /**
     * Get total count of pending segments.
     */
    public int getTotalPendingSegments() {
        return pendingSegments.values().stream()
            .mapToInt(List::size)
            .sum();
    }

    private String getString(JsonObject json, String field) {
        if (json.has(field) && !json.get(field).isJsonNull()) {
            return json.get(field).getAsString();
        }
        return null;
    }
}