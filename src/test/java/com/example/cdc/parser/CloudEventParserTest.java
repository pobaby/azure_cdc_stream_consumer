package com.example.cdc.parser;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for CloudEventParser.
 * Uses inline JSON strings to avoid file-based JSON escaping issues.
 */
class CloudEventParserTest {

    private CloudEventParser parser;

    @BeforeEach
    void setUp() {
        parser = new CloudEventParser();
    }

    @Test
    @DisplayName("Parse INSERT message successfully")
    void parseInsertMessage() throws ParseException {
        // Create valid CloudEvents JSON with properly escaped nested JSON strings
        String rawMessage = buildInsertMessage();

        CloudEventMessage cloudEvent = parser.parse(rawMessage);

        // Verify CloudEvents attributes
        assertNotNull(cloudEvent);
        assertEquals("1.0", cloudEvent.getSpecversion());
        assertEquals("com.microsoft.SQL.CES.DML.V1", cloudEvent.getType());
        assertEquals("d43f09a6-d13b-4902-86d4-17bdb5edb872", cloudEvent.getId());
        assertEquals(OperationType.INS, cloudEvent.getOperation());
        assertTrue(cloudEvent.isFinalsegment());
        assertEquals(0, cloudEvent.getSegmentindex());

        // Verify event source
        assertNotNull(cloudEvent.getData());
        EventSource source = cloudEvent.getData().getEventsource();
        assertNotNull(source);
        assertEquals("db1", source.getDb());
        assertEquals("dbo", source.getSchema());
        assertEquals("Purchases", source.getTbl());

        // Verify primary key
        assertNotNull(source.getPkkey());
        assertEquals(1, source.getPkkey().size());
        assertEquals("purchase_id", source.getPkkey().get(0).getColumnname());
        assertEquals("105", source.getPkkey().get(0).getValue());

        // Verify event row - INSERT should have empty old and populated current
        EventRow row = cloudEvent.getData().getEventrow();
        assertNotNull(row);
        assertTrue(row.getOld().isEmpty());
        assertFalse(row.getCurrent().isEmpty());
        assertEquals(105.0, row.getCurrent().get("purchase_id")); // Gson parses numbers as Double
        assertEquals("Anna Doe", row.getCurrent().get("customer_name"));
    }

    @Test
    @DisplayName("Parse UPDATE message successfully")
    void parseUpdateMessage() throws ParseException {
        String rawMessage = buildUpdateMessage();

        CloudEventMessage cloudEvent = parser.parse(rawMessage);

        assertNotNull(cloudEvent);
        assertEquals(OperationType.UPD, cloudEvent.getOperation());

        // UPDATE should have both old and current values
        EventRow row = cloudEvent.getData().getEventrow();
        assertNotNull(row);
        assertFalse(row.getOld().isEmpty());
        assertFalse(row.getCurrent().isEmpty());

        // Verify values changed
        assertEquals(1.0, row.getOld().get("quantity")); // Gson parses as Double
        assertEquals(5.0, row.getCurrent().get("quantity"));
    }

    @Test
    @DisplayName("Parse DELETE message successfully")
    void parseDeleteMessage() throws ParseException {
        String rawMessage = buildDeleteMessage();

        CloudEventMessage cloudEvent = parser.parse(rawMessage);

        assertNotNull(cloudEvent);
        assertEquals(OperationType.DEL, cloudEvent.getOperation());

        // DELETE should have old values and empty current
        EventRow row = cloudEvent.getData().getEventrow();
        assertNotNull(row);
        assertFalse(row.getOld().isEmpty());
        assertTrue(row.getCurrent().isEmpty());
    }

    @Test
    @DisplayName("Convert CloudEvent to simplified ChangeEvent - INSERT")
    void convertInsertToChangeEvent() throws ParseException {
        String rawMessage = buildInsertMessage();
        CloudEventMessage cloudEvent = parser.parse(rawMessage);

        ChangeEvent changeEvent = parser.convertToChangeEvent(cloudEvent);

        assertNotNull(changeEvent);
        assertEquals("d43f09a6-d13b-4902-86d4-17bdb5edb872", changeEvent.getEventId());
        assertEquals(OperationType.INS, changeEvent.getOperation());
        assertEquals("db1", changeEvent.getDatabase());
        assertEquals("dbo", changeEvent.getSchema());
        assertEquals("Purchases", changeEvent.getTableName());

        // Verify primary key map
        assertNotNull(changeEvent.getPrimaryKey());
        assertEquals(105, changeEvent.getPrimaryKey().get("purchase_id"));

        // INSERT: data populated, oldData null
        assertNotNull(changeEvent.getData());
        assertNull(changeEvent.getOldData());
    }

    @Test
    @DisplayName("Convert CloudEvent to simplified ChangeEvent - UPDATE")
    void convertUpdateToChangeEvent() throws ParseException {
        String rawMessage = buildUpdateMessage();
        CloudEventMessage cloudEvent = parser.parse(rawMessage);

        ChangeEvent changeEvent = parser.convertToChangeEvent(cloudEvent);

        assertNotNull(changeEvent);
        assertEquals(OperationType.UPD, changeEvent.getOperation());

        // UPDATE: both data and oldData populated
        assertNotNull(changeEvent.getData());
        assertNotNull(changeEvent.getOldData());
        assertEquals(5.0, changeEvent.getData().get("quantity"));
        assertEquals(1.0, changeEvent.getOldData().get("quantity"));
    }

    @Test
    @DisplayName("Convert CloudEvent to simplified ChangeEvent - DELETE")
    void convertDeleteToChangeEvent() throws ParseException {
        String rawMessage = buildDeleteMessage();
        CloudEventMessage cloudEvent = parser.parse(rawMessage);

        ChangeEvent changeEvent = parser.convertToChangeEvent(cloudEvent);

        assertNotNull(changeEvent);
        assertEquals(OperationType.DEL, changeEvent.getOperation());

        // DELETE: data null, oldData populated
        assertNull(changeEvent.getData());
        assertNotNull(changeEvent.getOldData());
        assertEquals(105.0, changeEvent.getOldData().get("purchase_id")); // Gson parses as Double
    }

    @Test
    @DisplayName("Throw ParseException for null message")
    void throwExceptionForNullMessage() {
        assertThrows(ParseException.class, () -> {
            parser.parse(null);
        });
    }

    @Test
    @DisplayName("Throw ParseException for empty message")
    void throwExceptionForEmptyMessage() {
        assertThrows(ParseException.class, () -> {
            parser.parse("");
        });
    }

    @Test
    @DisplayName("Throw ParseException for invalid JSON")
    void throwExceptionForInvalidJson() {
        assertThrows(ParseException.class, () -> {
            parser.parse("not valid json");
        });
    }

    // Helper methods to build properly formatted CloudEvents JSON messages

    private String buildInsertMessage() {
        // Build a valid CloudEvents message with proper nested JSON escaping
        return "{\"specversion\":\"1.0\",\"type\":\"com.microsoft.SQL.CES.DML.V1\",\"source\":\"/\",\"id\":\"d43f09a6-d13b-4902-86d4-17bdb5edb872\",\"logicalid\":\"d43f09a6-d13b-4902-86d4-17bdb5edb872\",\"time\":\"2025-03-14T16:45:20.650Z\",\"datacontenttype\":\"application/json\",\"operation\":\"INS\",\"segmentindex\":0,\"finalsegment\":true,\"data\":\"{\\\"eventsource\\\":{\\\"db\\\":\\\"db1\\\",\\\"schema\\\":\\\"dbo\\\",\\\"tbl\\\":\\\"Purchases\\\",\\\"cols\\\": [{\\\"name\\\":\\\"purchase_id\\\",\\\"type\\\":\\\"int\\\",\\\"index\\\":0},{\\\"name\\\":\\\"customer_name\\\",\\\"type\\\":\\\"varchar(100\\\",\\\"index\\\":1}],\\\"pkkey\\\": [{\\\"columnname\\\":\\\"purchase_id\\\",\\\"value\\\":\\\"105\\\"}],\\\"transaction\\\":{\\\"commitlsn\\\":\\\"0000002C:00000300:017C\\\",\\\"beginlsn\\\":\\\"0000002C:00000300:0179\\\",\\\"sequencenumber\\\":1,\\\"committime\\\":\\\"2025-03-14T16:45:20.650Z\\\"}},\\\"eventrow\\\":{\\\"old\\\":\\\"{}\\\",\\\"current\\\":\\\"{\\\\\\\"purchase_id\\\\\\\":105,\\\\\\\"customer_name\\\\\\\":\\\\\\\"Anna Doe\\\\\\\"}\\\"}}\"}";
    }

    private String buildUpdateMessage() {
        return "{\"specversion\":\"1.0\",\"type\":\"com.microsoft.SQL.CES.DML.V1\",\"source\":\"/\",\"id\":\"f52a18b7-c3d9-4803-95e8-38fce4f7c9a1\",\"logicalid\":\"f52a18b7-c3d9-4803-95e8-38fce4f7c9a1\",\"time\":\"2025-03-14T16:50:30.123Z\",\"datacontenttype\":\"application/json\",\"operation\":\"UPD\",\"segmentindex\":0,\"finalsegment\":true,\"data\":\"{\\\"eventsource\\\":{\\\"db\\\":\\\"db1\\\",\\\"schema\\\":\\\"dbo\\\",\\\"tbl\\\":\\\"Purchases\\\",\\\"cols\\\": [{\\\"name\\\":\\\"purchase_id\\\",\\\"type\\\":\\\"int\\\",\\\"index\\\":0},{\\\"name\\\":\\\"quantity\\\",\\\"type\\\":\\\"int\\\",\\\"index\\\":5}],\\\"pkkey\\\": [{\\\"columnname\\\":\\\"purchase_id\\\",\\\"value\\\":\\\"105\\\"}],\\\"transaction\\\":{\\\"commitlsn\\\":\\\"0000002D:00000320:018C\\\",\\\"beginlsn\\\":\\\"0000002D:00000320:0189\\\",\\\"sequencenumber\\\":2,\\\"committime\\\":\\\"2025-03-14T16:50:30.123Z\\\"}},\\\"eventrow\\\":{\\\"old\\\":\\\"{\\\\\\\"purchase_id\\\\\\\":105,\\\\\\\"quantity\\\\\\\":1}\\\",\\\"current\\\":\\\"{\\\\\\\"purchase_id\\\\\\\":105,\\\\\\\"quantity\\\\\\\":5}\\\"}}\"}";
    }

    private String buildDeleteMessage() {
        return "{\"specversion\":\"1.0\",\"type\":\"com.microsoft.SQL.CES.DML.V1\",\"source\":\"/\",\"id\":\"a7b82d5e-f1c8-4207-8b3a-41dcef8e6b2c\",\"logicalid\":\"a7b82d5e-f1c8-4207-8b3a-41dcef8e6b2c\",\"time\":\"2025-03-14T17:00:00.500Z\",\"datacontenttype\":\"application/json\",\"operation\":\"DEL\",\"segmentindex\":0,\"finalsegment\":true,\"data\":\"{\\\"eventsource\\\":{\\\"db\\\":\\\"db1\\\",\\\"schema\\\":\\\"dbo\\\",\\\"tbl\\\":\\\"Purchases\\\",\\\"cols\\\": [{\\\"name\\\":\\\"purchase_id\\\",\\\"type\\\":\\\"int\\\",\\\"index\\\":0}],\\\"pkkey\\\": [{\\\"columnname\\\":\\\"purchase_id\\\",\\\"value\\\":\\\"105\\\"}],\\\"transaction\\\":{\\\"commitlsn\\\":\\\"0000002E:00000340:019C\\\",\\\"beginlsn\\\":\\\"0000002E:00000340:0199\\\",\\\"sequencenumber\\\":3,\\\"committime\\\":\\\"2025-03-14T17:00:00.500Z\\\"}},\\\"eventrow\\\":{\\\"old\\\":\\\"{\\\\\\\"purchase_id\\\\\\\":105}\\\",\\\"current\\\":\\\"{}\\\"}}\"}";
    }
}