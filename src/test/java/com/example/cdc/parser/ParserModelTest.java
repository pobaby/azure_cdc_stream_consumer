package com.example.cdc.parser;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for parser model classes.
 */
class ParserModelTest {

    @Test
    @DisplayName("ChangeEvent all fields")
    void changeEventAllFields() {
        ChangeEvent event = new ChangeEvent();
        event.setEventId("test-id");
        event.setEventTime(Instant.now());
        event.setOperation(OperationType.INS);
        event.setDatabase("test_db");
        event.setSchema("dbo");
        event.setTableName("TestTable");

        Map<String, Object> primaryKey = new HashMap<>();
        primaryKey.put("id", 1);
        event.setPrimaryKey(primaryKey);

        Map<String, Object> data = new HashMap<>();
        data.put("id", 1);
        data.put("name", "Test");
        event.setData(data);

        Map<String, Object> oldData = new HashMap<>();
        oldData.put("id", 1);
        event.setOldData(oldData);

        assertEquals("test-id", event.getEventId());
        assertNotNull(event.getEventTime());
        assertEquals(OperationType.INS, event.getOperation());
        assertEquals("test_db", event.getDatabase());
        assertEquals("dbo", event.getSchema());
        assertEquals("TestTable", event.getTableName());
        assertNotNull(event.getPrimaryKey());
        assertNotNull(event.getData());
        assertNotNull(event.getOldData());
    }

    @Test
    @DisplayName("CloudEventMessage all fields")
    void cloudEventMessageAllFields() {
        CloudEventMessage msg = new CloudEventMessage();
        msg.setId("msg-id");
        msg.setSource("test-source");
        msg.setSpecversion("1.0");
        msg.setType("test-type");
        msg.setTime(Instant.now());
        msg.setLogicalid("logical-1");
        msg.setDatacontenttype("application/json");
        msg.setOperation(OperationType.INS);
        msg.setSegmentindex(0);
        msg.setFinalsegment(true);
        msg.setData(new ChangeEventData());

        assertEquals("msg-id", msg.getId());
        assertEquals("test-source", msg.getSource());
        assertEquals("1.0", msg.getSpecversion());
        assertEquals("test-type", msg.getType());
        assertNotNull(msg.getTime());
        assertEquals("logical-1", msg.getLogicalid());
        assertEquals("application/json", msg.getDatacontenttype());
        assertEquals(OperationType.INS, msg.getOperation());
        assertEquals(0, msg.getSegmentindex());
        assertTrue(msg.isFinalsegment());
        assertNotNull(msg.getData());
    }

    @Test
    @DisplayName("EventSource all fields")
    void eventSourceAllFields() {
        EventSource source = new EventSource();
        source.setDb("test_db");
        source.setSchema("dbo");
        source.setTbl("TestTable");
        source.setCols(List.of(new ColumnInfo()));
        source.setPkkey(List.of(new PrimaryKeyInfo()));
        source.setTransaction(new TransactionInfo());

        assertEquals("test_db", source.getDb());
        assertEquals("dbo", source.getSchema());
        assertEquals("TestTable", source.getTbl());
        assertNotNull(source.getCols());
        assertNotNull(source.getPkkey());
        assertNotNull(source.getTransaction());
    }

    @Test
    @DisplayName("EventRow all fields")
    void eventRowAllFields() {
        EventRow row = new EventRow();

        Map<String, Object> oldValues = new HashMap<>();
        oldValues.put("id", 1);
        row.setOld(oldValues);

        Map<String, Object> currentValues = new HashMap<>();
        currentValues.put("id", 2);
        row.setCurrent(currentValues);

        assertNotNull(row.getOld());
        assertNotNull(row.getCurrent());
    }

    @Test
    @DisplayName("ChangeEventData all fields")
    void changeEventDataAllFields() {
        ChangeEventData data = new ChangeEventData();
        data.setEventsource(new EventSource());
        data.setEventrow(new EventRow());
        data.setRawDataString("raw-data");

        assertNotNull(data.getEventsource());
        assertNotNull(data.getEventrow());
        assertEquals("raw-data", data.getRawDataString());
    }

    @Test
    @DisplayName("PrimaryKeyInfo all fields")
    void primaryKeyInfoAllFields() {
        PrimaryKeyInfo pk = new PrimaryKeyInfo();
        pk.setColumnname("id");
        pk.setValue("100");

        assertEquals("id", pk.getColumnname());
        assertEquals("100", pk.getValue());
    }

    @Test
    @DisplayName("TransactionInfo all fields")
    void transactionInfoAllFields() {
        TransactionInfo tx = new TransactionInfo();
        tx.setCommitlsn("lsn-100");
        tx.setBeginlsn("lsn-50");
        tx.setSequencenumber(5);
        tx.setCommittime("2024-01-01T00:00:00Z");

        assertEquals("lsn-100", tx.getCommitlsn());
        assertEquals("lsn-50", tx.getBeginlsn());
        assertEquals(5, tx.getSequencenumber());
        assertEquals("2024-01-01T00:00:00Z", tx.getCommittime());
    }

    @Test
    @DisplayName("ColumnInfo all fields")
    void columnInfoAllFields() {
        ColumnInfo col = new ColumnInfo();
        col.setName("id");
        col.setType("int");
        col.setIndex(0);

        assertEquals("id", col.getName());
        assertEquals("int", col.getType());
        assertEquals(0, col.getIndex());
    }

    @Test
    @DisplayName("ColumnMetaData all fields")
    void columnMetaDataAllFields() {
        ColumnMetaData meta = new ColumnMetaData("id", "int", 0);

        assertEquals("id", meta.getName());
        assertEquals("int", meta.getType());
        assertEquals(0, meta.getIndex());
    }
}