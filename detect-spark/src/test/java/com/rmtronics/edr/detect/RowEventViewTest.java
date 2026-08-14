package com.rmtronics.edr.detect;

import com.rmtronics.edr.common.EventView;
import com.rmtronics.edr.common.Fields;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.junit.jupiter.api.Test;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The adapter is the seam where a wrong type stops being a compile error and becomes a
 * detection that silently never fires, so every conversion the {@link EventView} contract
 * promises is asserted here rather than assumed.
 */
class RowEventViewTest {

    private static final Instant T0 = Instant.parse("2026-08-05T12:34:56Z");

    private static final List<String> COLUMNS = List.of(
            Fields.CUSTOMER_ID,
            Fields.EVENT_UNIQUE_ID,
            Fields.EVENT_NAME,
            Fields.EVENT_TIMESTAMP,
            Fields.SENSOR_ID,
            Fields.PROCESS_ID,
            Fields.DESTINATION_PORT,
            Fields.EXECUTABLE_FILE_NAME,
            Fields.PROCESS_START_TIME);

    private static final Map<String, Integer> INDEX = RowEventView.columnIndex(COLUMNS);

    private static EventView view(Object... cells) {
        return new RowEventView(RowFactory.create(cells), INDEX);
    }

    private static EventView standard() {
        return view("cust-1", "evt-1", "NetworkConnectOut", Timestamp.from(T0), "sensor-1",
                4100L, 443, "powershell.exe", Timestamp.from(T0.minusSeconds(60)));
    }

    /** A row is always exactly as wide as the projection, so short rows are never built. */
    private static EventView viewTimedBy(Object timestampCell) {
        return view("cust-1", "evt-1", "FileDelete", timestampCell, "sensor-1", null, null, null, null);
    }

    @Test
    void exposesTheMetadataTheEngineNavigatesBy() {
        EventView event = standard();

        assertEquals("cust-1", event.customerId());
        assertEquals("evt-1", event.eventUniqueId());
        assertEquals("NetworkConnectOut", event.eventName());
        assertEquals("sensor-1", event.sensorId());
        assertEquals(T0, event.timestamp());
    }

    @Test
    void integerFieldsComeBackAsLongWhateverIcebergStored() {
        // destination_port is INT in the table; a rule literal is always Long, and an
        // Integer here would compare unequal to it and never match
        assertEquals(4100L, standard().field(Fields.PROCESS_ID));
        assertEquals(443L, standard().field(Fields.DESTINATION_PORT));
        assertEquals(Long.class, standard().field(Fields.DESTINATION_PORT).getClass());
    }

    @Test
    void absentColumnsReadAsNull() {
        // command_line was never projected because no active rule mentions it
        assertNull(standard().field(Fields.COMMAND_LINE));
    }

    @Test
    void nullColumnsReadAsNull() {
        EventView event = view("cust-1", "evt-1", "FileDelete", Timestamp.from(T0), "sensor-1",
                null, null, null, null);

        assertNull(event.field(Fields.PROCESS_ID));
        assertNull(event.field(Fields.EXECUTABLE_FILE_NAME));
    }

    @Test
    void stringFieldsPassThrough() {
        assertEquals("powershell.exe", standard().field(Fields.EXECUTABLE_FILE_NAME));
    }

    @Test
    void timestampFieldsNormaliseToTheCanonicalUtcForm() {
        // whatever the session's datetime settings produce, a rule sees one spelling
        assertEquals("2026-08-05T12:33:56Z", standard().field(Fields.PROCESS_START_TIME));
    }

    @Test
    void readsEveryTimestampRepresentationSparkCanHandBack() {
        LocalDateTime naive = LocalDateTime.ofEpochSecond(T0.getEpochSecond(), 0, ZoneOffset.UTC);

        assertEquals(T0, viewTimedBy(Timestamp.from(T0)).timestamp());
        assertEquals(T0, viewTimedBy(T0).timestamp());
        assertEquals(T0, viewTimedBy(naive).timestamp());
    }

    @Test
    void aMissingTimestampIsFatalRatherThanSilent() {
        // event_timestamp is NOT NULL and always projected; if it is missing the run has
        // read something that is not the events table
        Row row = RowFactory.create("c", "e", "FileDelete", null, "s", null, null, null, null);

        assertThrows(IllegalStateException.class, () -> new RowEventView(row, INDEX).timestamp());
    }

    @Test
    void columnIndexFollowsTheProjectionOrder() {
        Map<String, Integer> index = RowEventView.columnIndex(List.of("a", "b", "c"));

        assertEquals(Map.of("a", 0, "b", 1, "c", 2), index);
    }
}
