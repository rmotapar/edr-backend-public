package com.rmtronics.edr.ingest;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericMapData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.rmtronics.edr.ingest.Wire.CUSTOMER;
import static com.rmtronics.edr.ingest.Wire.INGESTED_AT;
import static com.rmtronics.edr.ingest.Wire.accept;
import static com.rmtronics.edr.ingest.Wire.event;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * That values are placed by column name, not by declaration order. The schema used here is
 * deliberately shuffled and carries a column this job has never heard of — which is exactly
 * what {@code edr.events} looks like the day after someone adds a column to it. A positional
 * writer would put the customer id in the timestamp column and commit it without complaint.
 */
class EventRowMapperTest {

    /** The real columns, reordered, plus one this job does not know about. */
    private static final RowType SHUFFLED = (RowType) DataTypes.ROW(
            DataTypes.FIELD("ingested_at", DataTypes.TIMESTAMP(6)),
            DataTypes.FIELD("destination_port", DataTypes.INT()),
            DataTypes.FIELD("extras", DataTypes.MAP(DataTypes.STRING(), DataTypes.STRING())),
            DataTypes.FIELD("event_class", DataTypes.STRING()),
            DataTypes.FIELD("customer_id", DataTypes.STRING()),
            DataTypes.FIELD("process_id", DataTypes.BIGINT()),
            DataTypes.FIELD("event_timestamp", DataTypes.TIMESTAMP(6)),
            DataTypes.FIELD("threat_score", DataTypes.INT()),
            DataTypes.FIELD("event_unique_id", DataTypes.STRING())).getLogicalType();

    @Test
    void placesValuesByColumnNameNotByPosition() {
        NormalizedEvent e = accept(event("ProcessStart", """
                {"process_id": 4242, "unmapped_field": "keep me"}"""));

        RowData row = new EventRowMapper(SHUFFLED).toRowData(e);
        List<String> columns = SHUFFLED.getFieldNames();

        assertEquals(columns.size(), row.getArity());
        assertEquals(CUSTOMER, row.getString(columns.indexOf("customer_id")).toString());
        assertEquals("process", row.getString(columns.indexOf("event_class")).toString());
        assertEquals(4242L, row.getLong(columns.indexOf("process_id")));
        assertEquals(INGESTED_AT, row.getTimestamp(columns.indexOf("ingested_at"), 6).toInstant());
        assertEquals("2026-08-01T12:00:00Z",
                row.getTimestamp(columns.indexOf("event_timestamp"), 6).toInstant().toString());
    }

    @Test
    void leavesColumnsItHasNoValueForNull() {
        NormalizedEvent e = accept(event("ProcessStart", "{\"process_id\": 1}"));

        RowData row = new EventRowMapper(SHUFFLED).toRowData(e);
        List<String> columns = SHUFFLED.getFieldNames();

        // a column added to the table but not yet to this job: null, not a crash and not a shift
        assertTrue(row.isNullAt(columns.indexOf("threat_score")));
        assertTrue(row.isNullAt(columns.indexOf("destination_port")));
    }

    @Test
    void writesExtrasAsAMapColumn() {
        NormalizedEvent e = accept(event("ProcessStart", """
                {"process_id": 1, "unmapped_field": "keep me"}"""));

        RowData row = new EventRowMapper(SHUFFLED).toRowData(e);
        GenericMapData extras = (GenericMapData) row.getMap(SHUFFLED.getFieldNames().indexOf("extras"));

        assertEquals(1, extras.size());
        assertEquals(StringData.fromString("keep me"), extras.get(StringData.fromString("unmapped_field")));
    }

    @Test
    void writesAnEmptyMapRatherThanNullWhenNothingIsUnknown() {
        NormalizedEvent e = accept(event("SensorStart", "{}"));

        RowData row = new EventRowMapper(SHUFFLED).toRowData(e);
        int extras = SHUFFLED.getFieldNames().indexOf("extras");

        assertTrue(!row.isNullAt(extras) && row.getMap(extras).size() == 0,
                "extras['k'] must be a safe expression on every row");
    }
}
