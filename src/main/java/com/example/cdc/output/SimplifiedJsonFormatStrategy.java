package com.example.cdc.output;

import com.example.cdc.parser.ChangeEvent;
import com.example.cdc.parser.ColumnMetaData;
import com.example.cdc.parser.OperationType;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.List;

/**
 * Simplified JSON output format strategy.
 * Transforms CES CloudEvents format to a simplified, easier-to-process format.
 */
public class SimplifiedJsonFormatStrategy implements OutputFormatStrategy {

    private final Gson gson;

    /**
     * Create strategy with default Gson configuration.
     */
    public SimplifiedJsonFormatStrategy() {
        this.gson = new GsonBuilder()
            .setDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
            .serializeNulls()  // Serialize null values for consistency
            .disableHtmlEscaping()  // Avoid HTML escaping in strings
            .create();
    }

    @Override
    public byte[] serialize(ChangeEvent event) throws OutputException {
        if (event == null) {
            throw new OutputException("Event is null");
        }

        try {
            // Convert to simplified format
            SimplifiedChangeEvent simplified = convertToSimplified(event);
            String json = gson.toJson(simplified);
            return json.getBytes(StandardCharsets.UTF_8);
        } catch (Exception e) {
            throw new OutputException("Failed to serialize event to JSON", e);
        }
    }

    @Override
    public byte[] serializeBatch(List<ChangeEvent> events) throws OutputException {
        if (events == null || events.isEmpty()) {
            throw new OutputException("Events list is null or empty");
        }

        try {
            // Convert all events to simplified format
            List<SimplifiedChangeEvent> simplifiedList = events.stream()
                .map(this::convertToSimplified)
                .toList();

            String json = gson.toJson(simplifiedList);
            return json.getBytes(StandardCharsets.UTF_8);
        } catch (Exception e) {
            throw new OutputException("Failed to serialize batch to JSON", e);
        }
    }

    @Override
    public String getFormatName() {
        return "json";
    }

    @Override
    public String getFileExtension() {
        return ".json";
    }

    /**
     * Convert ChangeEvent to simplified format.
     * Key simplifications:
     * - Operation: INS/UPD/DEL → INSERT/UPDATE/DELETE
     * - Flatten eventsource structure to source object
     * - Remove column metadata (can be obtained from schema)
     * - Rename eventrow.old/current to oldData/data
     */
    private SimplifiedChangeEvent convertToSimplified(ChangeEvent event) {
        SimplifiedChangeEvent simplified = new SimplifiedChangeEvent();

        // Basic fields
        simplified.setEventId(event.getEventId());
        simplified.setEventTime(formatInstant(event.getEventTime()));
        simplified.setOperation(convertOperation(event.getOperation()));

        // Source info (flattened from eventsource)
        simplified.setSource(new SimplifiedSource(
            event.getDatabase(),
            event.getSchema(),
            event.getTableName()
        ));

        // Primary key
        simplified.setPrimaryKey(event.getPrimaryKey());

        // Data values based on operation
        simplified.setData(event.getData());

        // oldData: null for INSERT, populated for UPDATE/DELETE
        if (event.getOperation() == OperationType.INS) {
            simplified.setOldData(null);
        } else {
            simplified.setOldData(event.getOldData());
        }

        // Transaction info
        if (event.getCommitLsn() != null || event.getCommitTime() != null) {
            simplified.setTransaction(new SimplifiedTransaction(
                event.getCommitLsn(),
                formatInstant(event.getCommitTime())
            ));
        }

        return simplified;
    }

    /**
     * Convert operation type to human-readable format.
     */
    private String convertOperation(OperationType type) {
        if (type == null) {
            return null;
        }
        return type.getDisplayValue();  // INS → INSERT, UPD → UPDATE, DEL → DELETE
    }

    /**
     * Format Instant to ISO 8601 string.
     */
    private String formatInstant(Instant instant) {
        if (instant == null) {
            return null;
        }
        return DateTimeFormatter.ISO_INSTANT.format(instant);
    }

    // Inner classes for simplified JSON structure

    /**
     * Simplified change event model for JSON output.
     */
    static class SimplifiedChangeEvent {
        private String eventId;
        private String eventTime;
        private String operation;
        private SimplifiedSource source;
        private Object primaryKey;
        private Object data;
        private Object oldData;
        private SimplifiedTransaction transaction;

        public void setEventId(String eventId) { this.eventId = eventId; }
        public void setEventTime(String eventTime) { this.eventTime = eventTime; }
        public void setOperation(String operation) { this.operation = operation; }
        public void setSource(SimplifiedSource source) { this.source = source; }
        public void setPrimaryKey(Object primaryKey) { this.primaryKey = primaryKey; }
        public void setData(Object data) { this.data = data; }
        public void setOldData(Object oldData) { this.oldData = oldData; }
        public void setTransaction(SimplifiedTransaction transaction) { this.transaction = transaction; }
    }

    /**
     * Simplified source info (flattened from CES eventsource).
     */
    static class SimplifiedSource {
        private final String database;
        private final String schema;
        private final String table;

        public SimplifiedSource(String database, String schema, String table) {
            this.database = database;
            this.schema = schema;
            this.table = table;
        }
    }

    /**
     * Simplified transaction info.
     */
    static class SimplifiedTransaction {
        private final String commitLsn;
        private final String commitTime;

        public SimplifiedTransaction(String commitLsn, String commitTime) {
            this.commitLsn = commitLsn;
            this.commitTime = commitTime;
        }
    }
}