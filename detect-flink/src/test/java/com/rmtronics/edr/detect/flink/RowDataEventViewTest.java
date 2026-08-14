package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.common.EventView;
import com.rmtronics.edr.common.Fields;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** The Flink-to-rules-engine boundary, where the type contract is easy to break silently. */
class RowDataEventViewTest {

    private static final Instant T0 = Instant.parse("2026-08-05T09:00:00Z");

    private static final List<String> COLUMNS = List.of(
            Fields.CUSTOMER_ID, Fields.EVENT_UNIQUE_ID, Fields.EVENT_NAME, Fields.EVENT_TIMESTAMP,
            Fields.SENSOR_ID, Fields.PROCESS_ID, Fields.PROCESS_START_TIME,
            Fields.DESTINATION_PORT, Fields.TARGET_FILE);

    private static final RowType PROJECTED = EventsTable.projected(COLUMNS);
    private static final RowDataFields FIELDS = RowDataFields.of(PROJECTED);

    private static EventView view(Map<String, Object> values) {
        Map<String, Object> all = new HashMap<>(values);
        all.putIfAbsent(Fields.CUSTOMER_ID, "cust-1");
        all.putIfAbsent(Fields.EVENT_UNIQUE_ID, "evt-1");
        all.putIfAbsent(Fields.EVENT_NAME, "FileDelete");
        all.putIfAbsent(Fields.EVENT_TIMESTAMP, T0);
        all.putIfAbsent(Fields.SENSOR_ID, "sensor-a");
        return new RowDataEventView(EventsTable.row(PROJECTED, all), FIELDS);
    }

    @Test
    void readsTheIdentityColumnsEveryRunProjects() {
        EventView event = view(Map.of());

        assertEquals("cust-1", event.customerId());
        assertEquals("sensor-a", event.sensorId());
        assertEquals("evt-1", event.eventUniqueId());
        assertEquals("FileDelete", event.eventName());
        assertEquals(T0, event.timestamp());
    }

    /**
     * The contract says integers arrive as Long. destination_port is INT in Iceberg, so
     * without widening `destination_port == 443` would compare an Integer against the rule
     * parser's Long and silently never match — a false negative with no error anywhere.
     */
    @Test
    void widensIntColumnsToLongBecauseTheEventViewContractSaysSo() {
        EventView event = view(Map.of(Fields.DESTINATION_PORT, 443));

        assertInstanceOf(Long.class, event.field(Fields.DESTINATION_PORT));
        assertEquals(443L, event.field(Fields.DESTINATION_PORT));
    }

    @Test
    void leavesBigintColumnsAsLong() {
        EventView event = view(Map.of(Fields.PROCESS_ID, 4400L));

        assertInstanceOf(Long.class, event.field(Fields.PROCESS_ID));
        assertEquals(4400L, event.field(Fields.PROCESS_ID));
    }

    /**
     * A rule author writes timestamps as the canonical UTC string, so that is what a
     * comparison in the DSL sees. Both engines render through the same
     * {@link com.rmtronics.edr.common.Timestamps#format}, which is what stops a rule matching
     * on Spark and not on Flink.
     */
    @Test
    void rendersTimestampFieldsAsTheCanonicalUtcString() {
        assertEquals("2026-08-05T09:00:00Z",
                view(Map.of(Fields.PROCESS_START_TIME, T0)).field(Fields.PROCESS_START_TIME));
    }

    /** Sub-second precision survives: Iceberg stores micros and the column is TIMESTAMP(6). */
    @Test
    void keepsSubSecondPrecisionInRenderedTimestamps() {
        assertEquals("2026-08-05T09:00:00.123456Z",
                view(Map.of(Fields.PROCESS_START_TIME, T0.plusNanos(123_456_000)))
                        .field(Fields.PROCESS_START_TIME));
    }

    @Test
    void aColumnTheProjectionLeftOutReadsAsAbsent() {
        // source_ip_v4 is a real column that no rule in this projection references
        assertNull(view(Map.of()).field(Fields.SOURCE_IP_V4));
    }

    @Test
    void aProjectedButNullColumnAlsoReadsAsAbsent() {
        assertNull(view(Map.of()).field(Fields.TARGET_FILE));
    }

    /**
     * event_timestamp is NOT NULL in the DDL and always projected, so a null here means the
     * scan is wrong rather than the event being unusual. Failing loudly beats a detection
     * built on a timestamp of zero.
     */
    @Test
    void aMissingEventTimestampFailsRatherThanDefaulting() {
        Map<String, Object> values = new HashMap<>();
        values.put(Fields.EVENT_TIMESTAMP, null);
        RowData row = EventsTable.row(PROJECTED, values);

        assertThrows(IllegalStateException.class, () -> new RowDataEventView(row, FIELDS).timestamp());
    }

    /**
     * Iceberg's Schema.select returns fields in the TABLE's order, not the requested order.
     * Reading by the requested list would produce plausible values from the wrong columns,
     * so positions must come from the projected RowType — this pins that.
     */
    @Test
    void positionsFollowTheTableOrderNotTheRequestedOrder() {
        RowType projected = EventsTable.projected(
                List.of(Fields.SENSOR_ID, Fields.CUSTOMER_ID, Fields.EVENT_UNIQUE_ID));

        assertEquals(List.of(Fields.CUSTOMER_ID, Fields.EVENT_UNIQUE_ID, Fields.SENSOR_ID),
                projected.getFieldNames(),
                "if this ever matches the requested order, RowDataFields' warning is obsolete");
        assertEquals(2, RowDataFields.of(projected).required(Fields.SENSOR_ID).position());
    }
}
