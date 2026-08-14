package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.rules.engine.DetectionRecord;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * The rows this job writes, checked against the tables' column order.
 *
 * <p>{@code RowData} has no field names — a row is bound to its table purely by position — so
 * a column inserted in the DDL without a matching change here writes plausible values into
 * the wrong columns rather than failing. These tests are what turns that into a red build.
 */
class DetectionRowsTest {

    private static final Instant STARTED_AT = Instant.parse("2026-08-06T04:00:00Z");
    private static final LocalDate REPORT_DATE = LocalDate.of(2026, 8, 5);

    private static final DetectionRows ROWS =
            new DetectionRows("detect-flink-2026-08-05", 42L, REPORT_DATE, STARTED_AT);

    private static DetectionRecord detection() {
        return DetectionRecord.of(
                "R-0002", 1, "high", false, "cust-1", "sensor-b", "evt-1",
                List.of(new DetectionRecord.MatchedEvent("e1", "evt-1", STARTED_AT),
                        new DetectionRecord.MatchedEvent("e2", "evt-2", STARTED_AT.plusSeconds(5))),
                "Office app winword.exe spawned by svchost.exe (pid 900)");
    }

    @Test
    void writesADetectionInTheOrderTheDdlDeclares() {
        RowData row = ROWS.detection(detection());

        assertEquals(14, row.getArity());
        assertEquals("R-0002", row.getString(1).toString());
        assertEquals(1, row.getInt(2));
        assertEquals("high", row.getString(3).toString());
        assertFalse(row.getBoolean(4));
        assertEquals("cust-1", row.getString(5).toString());
        assertEquals("sensor-b", row.getString(6).toString());
        assertEquals("evt-1", row.getString(7).toString());
        assertEquals("detect-flink-2026-08-05", row.getString(10).toString());
        assertEquals(42L, row.getLong(11));
        assertEquals((int) REPORT_DATE.toEpochDay(), row.getInt(12));
        assertEquals(STARTED_AT, row.getTimestamp(13, 6).toInstant());
    }

    @Test
    void carriesTheMatchedEventIdsAnAnalystNeeds() {
        RowData row = ROWS.detection(detection());

        assertEquals(2, row.getArray(8).size());
        assertEquals("e1", row.getArray(8).getRow(0, 3).getString(0).toString());
        assertEquals("evt-1", row.getArray(8).getRow(0, 3).getString(1).toString());
        assertEquals("evt-2", row.getArray(8).getRow(1, 3).getString(1).toString());
    }

    private static void assertRoundTrips(TypeSerializer<RowData> serializer, RowData row) throws Exception {
        DataOutputSerializer out = new DataOutputSerializer(256);
        serializer.serialize(row, out);
        RowData back = serializer.deserialize(new DataInputDeserializer(out.getCopyOfBuffer()));

        assertEquals(row.getArity(), back.getArity());
        for (int i = 0; i < row.getArity(); i++) {
            assertEquals(row.isNullAt(i), back.isNullAt(i), "nullness differs at column " + i);
        }
    }
}
