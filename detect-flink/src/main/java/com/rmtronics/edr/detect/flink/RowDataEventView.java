package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.common.EventView;
import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.common.Timestamps;
import org.apache.flink.table.data.RowData;

import java.time.Instant;

/**
 * The one place Flink meets the rules engine. Everything above it — predicates, sequence
 * state machines, dedup identity — is plain Java that never learns which engine it is running
 * inside, which is why the same rules and the same {@code FusedDetector} produce the same
 * detections here as they do in {@code detect-spark} and in a unit test over a Map.
 *
 * <p>Like its Spark twin this is a view, not a copy: it holds the {@link RowData} and reads
 * through it. A 72h scan is billions of rows, so materialising a map per event would dominate
 * the run.
 *
 * <p><b>The view is only safe because the row it wraps is not reused.</b>
 * {@code FusedDetector} keeps bound events alive inside partial matches for up to the DSL's
 * 24h hop limit, so a recycled {@code RowData} would make a step-1 binding silently start
 * reading a much later event — producing false negatives and, worse, plausible false
 * positives. Records reach the pass out of Flink's {@code ExternalSorter}, which deserialises
 * a fresh instance per record, and Flink's object reuse is off by default. Both facts are
 * asserted by {@code RowDataEventViewTest#boundEventsSurviveLaterEvents} rather than assumed,
 * because if either changes this class must start copying instead.
 *
 * <p>Two conversions are contractual, not cosmetic, and are the same two the Spark adapter
 * documents. {@code source_port} and {@code destination_port} are {@code INT} in Iceberg but
 * the {@link EventView} contract says integers arrive as {@code Long} — without the widening,
 * {@code destination_port == 443} compares an Integer against the parser's Long and silently
 * never matches. And a timestamp reaches a rule author as the canonical UTC string they would
 * have written in the YAML, not as an engine-specific temporal type.
 */
public final class RowDataEventView implements EventView {

    private final RowData row;
    private final RowDataFields fields;

    public RowDataEventView(RowData row, RowDataFields fields) {
        this.row = row;
        this.fields = fields;
    }

    @Override
    public String eventName() {
        return string(Fields.EVENT_NAME);
    }

    @Override
    public Instant timestamp() {
        RowDataFields.Field field = fields.required(Fields.EVENT_TIMESTAMP);
        if (row.isNullAt(field.position())) {
            throw new IllegalStateException(
                    "event_timestamp is missing — it is NOT NULL in edr.events and always projected");
        }
        return row.getTimestamp(field.position(), field.precision()).toInstant();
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
        RowDataFields.Field field = fields.field(name);
        // null for a column the projection left out, which is the normal case: a rule that
        // never mentions source_ip_v4 does not pay to read it, and the engine treats a
        // missing field and an absent field identically
        if (field == null || row.isNullAt(field.position())) {
            return null;
        }
        int at = field.position();
        return switch (field.kind()) {
            case STRING -> row.getString(at).toString();
            // widened even though the column is INT: see the class comment
            case INT -> (long) row.getInt(at);
            case LONG -> row.getLong(at);
            case TIMESTAMP -> Timestamps.format(row.getTimestamp(at, field.precision()).toInstant());
            case BOOLEAN -> String.valueOf(row.getBoolean(at));
            case OTHER -> String.valueOf(row.getString(at));
        };
    }

    private String string(String name) {
        RowDataFields.Field field = fields.field(name);
        if (field == null || row.isNullAt(field.position())) {
            return null;
        }
        return row.getString(field.position()).toString();
    }
}
