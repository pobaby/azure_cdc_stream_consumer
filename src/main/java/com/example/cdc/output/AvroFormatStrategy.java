package com.example.cdc.output;

import com.example.cdc.parser.ChangeEvent;
import com.example.cdc.parser.OperationType;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Avro output format strategy.
 * Serializes change events to Avro binary format for efficient storage.
 */
public class AvroFormatStrategy implements OutputFormatStrategy {

    /**
     * Avro schema for ChangeEvent.
     */
    private static final Schema CHANGE_EVENT_SCHEMA;

    static {
        // Build schema using proper Avro SchemaBuilder methods
        Schema stringMapSchema = Schema.createMap(Schema.create(Schema.Type.STRING));
        Schema nullableStringMapSchema = Schema.createUnion(Schema.create(Schema.Type.NULL), stringMapSchema);
        Schema nullableStringSchema = Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.STRING));
        Schema nullableLongSchema = Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.LONG));

        CHANGE_EVENT_SCHEMA = SchemaBuilder.record("ChangeEvent")
            .namespace("com.example.cdc")
            .fields()
                .name("eventId").type().stringType().noDefault()
                .name("eventTime").type().longType().noDefault()  // Epoch milliseconds
                .name("operation").type().enumeration("Operation")
                    .symbols("INSERT", "UPDATE", "DELETE").noDefault()
                .name("database").type().stringType().noDefault()
                .name("schema").type().stringType().noDefault()
                .name("table").type().stringType().noDefault()
                .name("primaryKey").type(stringMapSchema).noDefault()
                .name("data").type(nullableStringMapSchema).noDefault()
                .name("oldData").type(nullableStringMapSchema).noDefault()
                .name("commitLsn").type(nullableStringSchema).noDefault()
                .name("commitTime").type(nullableLongSchema).noDefault()
            .endRecord();
    }

    @Override
    public byte[] serialize(ChangeEvent event) throws OutputException {
        if (event == null) {
            throw new OutputException("Event is null");
        }

        try {
            GenericRecord record = createAvroRecord(event);

            ByteArrayOutputStream out = new ByteArrayOutputStream();
            BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
            GenericDatumWriter<GenericRecord> writer = new GenericDatumWriter<>(CHANGE_EVENT_SCHEMA);

            writer.write(record, encoder);
            encoder.flush();

            return out.toByteArray();
        } catch (IOException e) {
            throw new OutputException("Failed to serialize event to Avro", e);
        }
    }

    @Override
    public byte[] serializeBatch(List<ChangeEvent> events) throws OutputException {
        if (events == null || events.isEmpty()) {
            throw new OutputException("Events list is null or empty");
        }

        try {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
            GenericDatumWriter<GenericRecord> writer = new GenericDatumWriter<>(CHANGE_EVENT_SCHEMA);

            // Write each record sequentially
            for (ChangeEvent event : events) {
                GenericRecord record = createAvroRecord(event);
                writer.write(record, encoder);
            }

            encoder.flush();
            return out.toByteArray();
        } catch (IOException e) {
            throw new OutputException("Failed to serialize batch to Avro", e);
        }
    }

    @Override
    public String getFormatName() {
        return "avro";
    }

    @Override
    public String getFileExtension() {
        return ".avro";
    }

    /**
     * Get the Avro schema for change events.
     */
    public Schema getSchema() {
        return CHANGE_EVENT_SCHEMA;
    }

    /**
     * Create Avro record from ChangeEvent.
     */
    private GenericRecord createAvroRecord(ChangeEvent event) {
        GenericRecord record = new GenericData.Record(CHANGE_EVENT_SCHEMA);

        // Basic fields
        record.put("eventId", event.getEventId());
        record.put("eventTime", event.getEventTime() != null ?
            event.getEventTime().toEpochMilli() : 0L);

        // Operation enum - must use EnumSymbol for Avro enum
        Schema operationSchema = CHANGE_EVENT_SCHEMA.getField("operation").schema();
        String operationValue = convertOperation(event.getOperation());
        record.put("operation", new GenericData.EnumSymbol(operationSchema, operationValue));

        // Source fields (flattened)
        record.put("database", event.getDatabase());
        record.put("schema", event.getSchema());
        record.put("table", event.getTableName());

        // Primary key as string map
        record.put("primaryKey", convertMapToStrings(event.getPrimaryKey()));

        // Data values (can be null for DELETE)
        record.put("data", event.getData() != null ?
            convertMapToStrings(event.getData()) : null);

        // Old data (null for INSERT)
        record.put("oldData", event.getOldData() != null ?
            convertMapToStrings(event.getOldData()) : null);

        // Transaction info
        record.put("commitLsn", event.getCommitLsn());
        record.put("commitTime", event.getCommitTime() != null ?
            event.getCommitTime().toEpochMilli() : null);

        return record;
    }

    /**
     * Convert operation type to Avro enum value.
     */
    private String convertOperation(OperationType type) {
        if (type == null) {
            return "INSERT";  // Default
        }
        return type.getDisplayValue();
    }

    /**
     * Convert map values to strings for Avro serialization.
     * Avro requires consistent types, so we convert all values to strings.
     */
    private Map<String, String> convertMapToStrings(Map<String, Object> map) {
        if (map == null) {
            return new HashMap<>();
        }

        Map<String, String> stringMap = new HashMap<>();
        for (Map.Entry<String, Object> entry : map.entrySet()) {
            Object value = entry.getValue();
            String stringValue = (value != null) ? String.valueOf(value) : null;
            stringMap.put(entry.getKey(), stringValue);
        }
        return stringMap;
    }
}