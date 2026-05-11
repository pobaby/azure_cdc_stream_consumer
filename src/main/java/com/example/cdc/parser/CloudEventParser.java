package com.example.cdc.parser;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonObject;
import com.google.gson.reflect.TypeToken;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Type;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Parser for CES CloudEvents messages.
 * Parses the CloudEvents JSON format and extracts change event data.
 */
public class CloudEventParser {

    private static final Logger log = LoggerFactory.getLogger(CloudEventParser.class);

    private final Gson gson;
    private final SplitAssembler splitAssembler;

    /**
     * Create parser with default Gson configuration.
     */
    public CloudEventParser() {
        this.gson = createGson();
        this.splitAssembler = new SplitAssembler();
    }

    /**
     * Create parser with custom SplitAssembler.
     *
     * @param splitAssembler custom split assembler for testing
     */
    public CloudEventParser(SplitAssembler splitAssembler) {
        this.gson = createGson();
        this.splitAssembler = splitAssembler;
    }

    /**
     * Create Gson with custom type adapters.
     */
    private Gson createGson() {
        return new GsonBuilder()
            .registerTypeAdapter(Instant.class, new InstantDeserializer())
            .registerTypeAdapter(OperationType.class, new OperationTypeDeserializer())
            .setDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
            .create();
    }

    /**
     * Parse raw CloudEvents JSON message into CloudEventMessage.
     *
     * @param rawMessage raw JSON string from Event Hubs/Kafka
     * @return parsed CloudEventMessage, or null if split message is incomplete
     * @throws ParseException if parsing fails
     */
    public CloudEventMessage parse(String rawMessage) throws ParseException {
        if (rawMessage == null || rawMessage.isEmpty()) {
            throw new ParseException("Raw message is null or empty");
        }

        try {
            log.debug("Parsing CloudEvents message");

            // Parse top-level CloudEvents attributes
            JsonObject root = gson.fromJson(rawMessage, JsonObject.class);

            CloudEventMessage message = new CloudEventMessage();
            message.setSpecversion(getString(root, "specversion"));
            message.setType(getString(root, "type"));
            message.setSource(getString(root, "source"));
            message.setId(getString(root, "id"));
            message.setLogicalid(getString(root, "logicalid"));
            message.setTime(parseInstant(getString(root, "time")));
            message.setDatacontenttype(getString(root, "datacontenttype"));
            message.setOperation(parseOperation(getString(root, "operation")));
            message.setSegmentindex(getInt(root, "segmentindex", 0));
            message.setFinalsegment(getBoolean(root, "finalsegment", true));

            // Parse data field (nested JSON string)
            String dataStr = getString(root, "data");
            if (dataStr != null && !dataStr.isEmpty()) {
                ChangeEventData data = parseChangeEventData(dataStr);
                // Store raw data string for split assembly
                data.setRawDataString(dataStr);
                message.setData(data);
            }

            log.debug("Parsed message: id={}, operation={}, segment={}, final={}",
                message.getId(), message.getOperation(),
                message.getSegmentindex(), message.isFinalsegment());

            // Handle split message assembly
            if (message.getSegmentindex() > 0 || !message.isFinalsegment()) {
                log.debug("Message is split, assembling with logicalid={}", message.getLogicalid());
                return splitAssembler.assemble(message);
            }

            return message;

        } catch (Exception e) {
            throw new ParseException("Failed to parse CloudEvents message", e);
        }
    }

    /**
     * Parse the nested data field of CloudEvents.
     *
     * @param dataStr JSON string from data field
     * @return parsed ChangeEventData
     */
    private ChangeEventData parseChangeEventData(String dataStr) {
        JsonObject dataJson = gson.fromJson(dataStr, JsonObject.class);

        ChangeEventData data = new ChangeEventData();

        // Parse eventsource
        JsonObject sourceJson = dataJson.getAsJsonObject("eventsource");
        if (sourceJson != null) {
            EventSource source = parseEventSource(sourceJson);
            data.setEventsource(source);
        }

        // Parse eventrow (old and current are JSON strings, need secondary parsing)
        JsonObject eventrowJson = dataJson.getAsJsonObject("eventrow");
        if (eventrowJson != null) {
            EventRow row = parseEventRow(eventrowJson);
            data.setEventrow(row);
        }

        return data;
    }

    /**
     * Parse eventsource from data JSON.
     */
    private EventSource parseEventSource(JsonObject sourceJson) {
        EventSource source = new EventSource();
        source.setDb(getString(sourceJson, "db"));
        source.setSchema(getString(sourceJson, "schema"));
        source.setTbl(getString(sourceJson, "tbl"));

        // Parse columns
        if (sourceJson.has("cols")) {
            Type listType = new TypeToken<List<ColumnInfo>>(){}.getType();
            List<ColumnInfo> cols = gson.fromJson(sourceJson.getAsJsonArray("cols"), listType);
            source.setCols(cols);
        }

        // Parse primary keys
        if (sourceJson.has("pkkey")) {
            Type listType = new TypeToken<List<PrimaryKeyInfo>>(){}.getType();
            List<PrimaryKeyInfo> pkkey = gson.fromJson(sourceJson.getAsJsonArray("pkkey"), listType);
            source.setPkkey(pkkey);
        }

        // Parse transaction
        if (sourceJson.has("transaction")) {
            TransactionInfo transaction = gson.fromJson(
                sourceJson.getAsJsonObject("transaction"), TransactionInfo.class);
            source.setTransaction(transaction);
        }

        return source;
    }

    /**
     * Parse eventrow from data JSON.
     * old and current fields are JSON strings that need secondary parsing.
     */
    private EventRow parseEventRow(JsonObject eventrowJson) {
        EventRow row = new EventRow();

        // Parse old values (JSON string -> Map)
        String oldStr = getString(eventrowJson, "old");
        if (oldStr != null && !oldStr.isEmpty() && !oldStr.equals("{}")) {
            Type mapType = new TypeToken<Map<String, Object>>(){}.getType();
            Map<String, Object> oldValues = gson.fromJson(oldStr, mapType);
            row.setOld(oldValues != null ? oldValues : new HashMap<>());
        } else {
            row.setOld(new HashMap<>());
        }

        // Parse current values (JSON string -> Map)
        String currentStr = getString(eventrowJson, "current");
        if (currentStr != null && !currentStr.isEmpty() && !currentStr.equals("{}")) {
            Type mapType = new TypeToken<Map<String, Object>>(){}.getType();
            Map<String, Object> currentValues = gson.fromJson(currentStr, mapType);
            row.setCurrent(currentValues != null ? currentValues : new HashMap<>());
        } else {
            row.setCurrent(new HashMap<>());
        }

        return row;
    }

    /**
     * Convert CloudEventMessage to simplified ChangeEvent for output.
     *
     * @param cloudEvent parsed CloudEvents message
     * @return simplified ChangeEvent
     */
    public ChangeEvent convertToChangeEvent(CloudEventMessage cloudEvent) {
        if (cloudEvent == null || cloudEvent.getData() == null) {
            return null;
        }

        ChangeEvent event = new ChangeEvent();
        event.setEventId(cloudEvent.getId());
        event.setEventTime(cloudEvent.getTime());
        event.setOperation(cloudEvent.getOperation());

        EventSource source = cloudEvent.getData().getEventsource();
        if (source != null) {
            event.setDatabase(source.getDb());
            event.setSchema(source.getSchema());
            event.setTableName(source.getTbl());

            // Convert primary key list to map
            if (source.getPkkey() != null) {
                Map<String, Object> primaryKey = new HashMap<>();
                for (PrimaryKeyInfo pk : source.getPkkey()) {
                    primaryKey.put(pk.getColumnname(), parseValue(pk.getValue()));
                }
                event.setPrimaryKey(primaryKey);
            }

            // Set transaction info
            if (source.getTransaction() != null) {
                event.setCommitLsn(source.getTransaction().getCommitlsn());
                event.setCommitTime(parseInstant(source.getTransaction().getCommittime()));
            }

            // Convert column metadata
            if (source.getCols() != null) {
                Map<String, ColumnMetaData> columns = new HashMap<>();
                for (ColumnInfo col : source.getCols()) {
                    columns.put(col.getName(), new ColumnMetaData(
                        col.getName(), col.getType(), col.getIndex()));
                }
                event.setColumns(columns);
            }
        }

        // Set before and after values based on operation type
        EventRow row = cloudEvent.getData().getEventrow();
        if (row != null) {
            switch (cloudEvent.getOperation()) {
                case INS:
                    // INSERT: only current values
                    event.setData(row.getCurrent());
                    event.setOldData(null);
                    break;
                case UPD:
                    // UPDATE: both old and current values
                    event.setData(row.getCurrent());
                    event.setOldData(row.getOld());
                    break;
                case DEL:
                    // DELETE: only old values
                    event.setData(null);
                    event.setOldData(row.getOld());
                    break;
            }
        }

        return event;
    }

    /**
     * Parse value string to appropriate type.
     */
    private Object parseValue(String value) {
        if (value == null) {
            return null;
        }
        // Try to parse as number
        try {
            if (value.contains(".")) {
                return Double.parseDouble(value);
            }
            long longValue = Long.parseLong(value);
            if (longValue >= Integer.MIN_VALUE && longValue <= Integer.MAX_VALUE) {
                return (int) longValue;
            }
            return longValue;
        } catch (NumberFormatException e) {
            // Return as string
            return value;
        }
    }

    // Helper methods for JSON parsing

    private String getString(JsonObject json, String field) {
        if (json.has(field) && !json.get(field).isJsonNull()) {
            return json.get(field).getAsString();
        }
        return null;
    }

    private int getInt(JsonObject json, String field, int defaultValue) {
        if (json.has(field) && !json.get(field).isJsonNull()) {
            return json.get(field).getAsInt();
        }
        return defaultValue;
    }

    private boolean getBoolean(JsonObject json, String field, boolean defaultValue) {
        if (json.has(field) && !json.get(field).isJsonNull()) {
            return json.get(field).getAsBoolean();
        }
        return defaultValue;
    }

    private Instant parseInstant(String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        return Instant.parse(value);
    }

    private OperationType parseOperation(String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        return OperationType.fromCesValue(value);
    }
}