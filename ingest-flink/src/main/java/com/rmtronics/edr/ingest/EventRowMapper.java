package com.rmtronics.edr.ingest;

import com.rmtronics.edr.common.Fields;
import org.apache.flink.table.data.GenericMapData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.RowType;

import java.io.Serializable;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * {@link NormalizedEvent} to the {@code RowData} the Iceberg sink writes.
 *
 * <p>Fields are placed <b>by column name</b>, using the column order the catalog reports for
 * the live table rather than an order hard-coded here. Positional RowData is the classic way
 * to corrupt an Iceberg table quietly: add a column in the middle, and a positional writer
 * shifts every value one slot to the left, producing a table that is wrong but neither
 * errors nor fails a schema check. Resolving names against the table's own schema costs one
 * array lookup per column and makes that failure mode impossible.
 */
final class EventRowMapper implements Serializable {

    private static final long serialVersionUID = 1L;

    // columns that exist only in the table, not on the wire
    static final String EVENT_CLASS = "event_class";
    static final String EXTRAS = "extras";
    static final String INGESTED_AT = "ingested_at";

    private final String[] columns;

    EventRowMapper(RowType tableRowType) {
        List<String> names = tableRowType.getFieldNames();
        this.columns = names.toArray(new String[0]);
    }

    RowData toRowData(NormalizedEvent e) {
        GenericRowData row = new GenericRowData(columns.length);
        for (int i = 0; i < columns.length; i++) {
            row.setField(i, valueOf(columns[i], e));
        }
        return row;
    }

    /** Null for a column we have no value for — including one added to the table but not yet to this job. */
    private static Object valueOf(String column, NormalizedEvent e) {
        return switch (column) {
            case Fields.CUSTOMER_ID -> string(e.customerId());
            case Fields.EVENT_UNIQUE_ID -> string(e.eventUniqueId());
            case Fields.EVENT_NAME -> string(e.eventName());
            case EVENT_CLASS -> string(e.eventClass());
            case Fields.EVENT_TIMESTAMP -> timestamp(e.eventTimestamp());
            case Fields.SENSOR_ID -> string(e.sensorId());
            case Fields.SENSOR_VERSION -> string(e.sensorVersion());
            case Fields.PROCESS_ID -> e.processId();
            case Fields.PROCESS_START_TIME -> timestamp(e.processStartTime());
            case Fields.PARENT_PROCESS_ID -> e.parentProcessId();
            case Fields.EXECUTABLE_FILE_NAME -> string(e.executableFileName());
            case Fields.COMMAND_LINE -> string(e.commandLine());
            case Fields.TARGET_FILE -> string(e.targetFile());
            case Fields.SOURCE_IP_V4 -> string(e.sourceIpV4());
            case Fields.SOURCE_PORT -> e.sourcePort();
            case Fields.DESTINATION_IP_V4 -> string(e.destinationIpV4());
            case Fields.DESTINATION_PORT -> e.destinationPort();
            case EXTRAS -> map(e.extras());
            case INGESTED_AT -> timestamp(e.ingestedAt());
            default -> null;
        };
    }

    static StringData string(String value) {
        return value == null ? null : StringData.fromString(value);
    }

    /**
     * The same encoding serves an Iceberg {@code timestamp} and a {@code timestamptz}: both
     * read TimestampData as epoch-relative, and the Instant is already UTC-normalised by
     * {@link com.rmtronics.edr.common.Timestamps}.
     */
    static TimestampData timestamp(Instant value) {
        return value == null ? null : TimestampData.fromInstant(value);
    }

    private static GenericMapData map(Map<String, String> extras) {
        Map<StringData, StringData> encoded = new HashMap<>(Math.max(4, extras.size() * 2));
        extras.forEach((k, v) -> encoded.put(StringData.fromString(k), StringData.fromString(v)));
        return new GenericMapData(encoded);
    }
}
