package com.rmtronics.edr.detect;

import com.rmtronics.edr.common.EventView;
import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.common.Timestamps;
import org.apache.spark.sql.Row;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The one place Spark meets the rules engine. Everything above it — predicates, sequence
 * state machines, dedup identity — is plain Java that never learns it is running inside a
 * Spark task, which is why the same rules run unchanged in a unit test over a Map and
 * would run unchanged in a Flink operator.
 *
 * <p>The adapter is a view, not a copy: it holds the {@link Row} and reads through it.
 * A 72h scan is billions of rows, so materialising a map per event would dominate the run.
 *
 * <p>Two conversions are contractual, not cosmetic. {@code source_port} and
 * {@code destination_port} are {@code INT} in Iceberg but the {@link EventView} contract
 * says integers arrive as {@code Long} — without the widening, {@code destination_port == 443}
 * compares an Integer against the parser's Long and silently never matches. And timestamp
 * columns come back as {@code java.sql.Timestamp}, {@code Instant} or {@code LocalDateTime}
 * depending on the session's datetime settings, so all three normalise to the canonical
 * UTC string form a rule author would have written.
 */
public final class RowEventView implements EventView {

    private final Row row;
    private final Map<String, Integer> columns;

    /**
     * @param columns column name to position, built once per partition by
     *                {@link #columnIndex(List)} — a lookup per field per row is measurable
     *                at this volume, a schema walk per row would not be affordable
     */
    public RowEventView(Row row, Map<String, Integer> columns) {
        this.row = row;
        this.columns = columns;
    }

    /** Positions of the projected columns, in the order they were selected. */
    public static Map<String, Integer> columnIndex(List<String> columnNames) {
        Map<String, Integer> index = new HashMap<>();
        for (int i = 0; i < columnNames.size(); i++) {
            index.put(columnNames.get(i), i);
        }
        return Map.copyOf(index);
    }

    @Override
    public String eventName() {
        return string(Fields.EVENT_NAME);
    }

    @Override
    public Instant timestamp() {
        Object value = raw(Fields.EVENT_TIMESTAMP);
        if (value == null) {
            throw new IllegalStateException(
                    "event_timestamp is missing — it is NOT NULL in edr.events and always projected");
        }
        return toInstant(value);
    }

    @Override
    public String eventUniqueId() {
        return string(Fields.EVENT_UNIQUE_ID);
    }

    @Override
    public String sensorId() {
        return string(Fields.SENSOR_ID);
    }

    @Override
    public String customerId() {
        return string(Fields.CUSTOMER_ID);
    }

    @Override
    public Object field(String name) {
        Object value = raw(name);
        if (value == null) {
            return null;
        }
        if (Fields.INTEGER_FIELDS.contains(name)) {
            return ((Number) value).longValue();
        }
        return switch (value) {
            case String text -> text;
            case java.sql.Timestamp sqlTimestamp -> Timestamps.format(sqlTimestamp.toInstant());
            case Instant instant -> Timestamps.format(instant);
            case LocalDateTime local -> Timestamps.format(local.toInstant(ZoneOffset.UTC));
            default -> String.valueOf(value);
        };
    }

    /**
     * Null for a column the projection left out, which is the normal case: a rule that
     * never mentions {@code source_ip_v4} does not pay to read it, and the engine treats a
     * missing field and an absent field identically.
     */
    private Object raw(String name) {
        Integer position = columns.get(name);
        if (position == null || row.isNullAt(position)) {
            return null;
        }
        return row.get(position);
    }

    private String string(String name) {
        Object value = raw(name);
        return value == null ? null : String.valueOf(value);
    }

    static Instant toInstant(Object value) {
        return switch (value) {
            case java.sql.Timestamp sqlTimestamp -> sqlTimestamp.toInstant();
            case Instant instant -> instant;
            case LocalDateTime local -> local.toInstant(ZoneOffset.UTC);
            case String text -> Timestamps.parse(text);
            default -> throw new IllegalStateException(
                    "unsupported timestamp representation " + value.getClass());
        };
    }
}
