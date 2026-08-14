package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.common.Fields;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.Schema;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.types.Types;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * {@code edr.events} as Iceberg sees it, for tests that must not depend on a live catalog.
 *
 * <p>The column types and their order mirror {@link com.rmtronics.edr.common.Tables#CREATE_EVENTS}.
 * That duplication is the point: a test that built its rows from the projection list would
 * agree with the job by construction and could never catch the ordering trap
 * {@link RowDataFields} exists to avoid — Iceberg's {@code Schema.select} returns fields in
 * the <b>table's</b> order, not the requested one.
 *
 * <p><b>Timestamps are {@code withZone}, and that is not a detail.</b> The DDL says
 * {@code TIMESTAMP}, but the tables are created by Spark, and Spark's {@code TIMESTAMP} maps
 * to Iceberg {@code timestamptz} — so every timestamp column here arrives as Flink's
 * {@code LocalZonedTimestampType}, not {@code TimestampType}. This fixture said
 * {@code withoutZone} until 2026-08-07, which is why a ClassCastException in
 * {@link RowDataFields} survived a green test suite and failed on the first cluster run. A
 * fixture that disagrees with the live table tests the fixture.
 */
final class EventsTable {

    static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, Fields.CUSTOMER_ID, Types.StringType.get()),
            Types.NestedField.required(2, Fields.EVENT_UNIQUE_ID, Types.StringType.get()),
            Types.NestedField.required(3, Fields.EVENT_NAME, Types.StringType.get()),
            Types.NestedField.required(4, "event_class", Types.StringType.get()),
            Types.NestedField.required(5, Fields.EVENT_TIMESTAMP, Types.TimestampType.withZone()),
            Types.NestedField.required(6, Fields.SENSOR_ID, Types.StringType.get()),
            Types.NestedField.optional(7, Fields.SENSOR_VERSION, Types.StringType.get()),
            Types.NestedField.optional(8, Fields.PROCESS_ID, Types.LongType.get()),
            Types.NestedField.optional(9, Fields.PROCESS_START_TIME, Types.TimestampType.withZone()),
            Types.NestedField.optional(10, Fields.PARENT_PROCESS_ID, Types.LongType.get()),
            Types.NestedField.optional(11, Fields.EXECUTABLE_FILE_NAME, Types.StringType.get()),
            Types.NestedField.optional(12, Fields.COMMAND_LINE, Types.StringType.get()),
            Types.NestedField.optional(13, Fields.TARGET_FILE, Types.StringType.get()),
            Types.NestedField.optional(14, Fields.SOURCE_IP_V4, Types.StringType.get()),
            // INT, not LONG, exactly as the DDL declares it — the widening this forces on
            // RowDataEventView is a contract, not an accident
            Types.NestedField.optional(15, Fields.SOURCE_PORT, Types.IntegerType.get()),
            Types.NestedField.optional(16, Fields.DESTINATION_IP_V4, Types.StringType.get()),
            Types.NestedField.optional(17, Fields.DESTINATION_PORT, Types.IntegerType.get()),
            Types.NestedField.optional(18, "extras",
                    Types.MapType.ofOptional(20, 21, Types.StringType.get(), Types.StringType.get())),
            Types.NestedField.optional(19, "ingested_at", Types.TimestampType.withZone()));

    static RowType projected(List<String> columns) {
        return FlinkSchemaUtil.convert(SCHEMA.select(columns));
    }

    /** Builds a row of the projected shape, positionally, from a name-keyed map of values. */
    static RowData row(RowType projected, Map<String, Object> values) {
        GenericRowData row = new GenericRowData(projected.getFieldCount());
        for (int i = 0; i < projected.getFieldCount(); i++) {
            row.setField(i, encode(values.get(projected.getFieldNames().get(i))));
        }
        return row;
    }

    private static Object encode(Object value) {
        return switch (value) {
            case null -> null;
            case String text -> StringData.fromString(text);
            case Instant instant -> TimestampData.fromInstant(instant);
            case Integer number -> number;
            case Long number -> number;
            default -> throw new IllegalArgumentException("no encoding for " + value.getClass());
        };
    }

    private EventsTable() {
    }
}
