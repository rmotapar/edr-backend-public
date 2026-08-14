package com.rmtronics.edr.detect.flink;

import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.utils.LogicalTypeChecks;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

/**
 * Where a projected column sits in a {@link org.apache.flink.table.data.RowData}, and how to
 * read it.
 *
 * <p>Built once per partition, not once per row: at a 72h scan's volume a schema walk per
 * field per row would dominate the pass. That is the same reasoning as {@code RowEventView}'s
 * column index on the Spark side, with one extra job — {@code RowData} has no generic
 * {@code get(i)}, so the accessor has to know the column's type as well as its position.
 *
 * <p><b>Positions come from the projected {@link RowType}, never from the requested column
 * list.</b> Iceberg's {@code Schema.select} returns fields in the <i>table's</i> order, not
 * the order they were asked for, so indexing by the {@code ScanProjection} list would read
 * the right number of columns in the wrong order — a bug that produces plausible values
 * rather than an error.
 */
public final class RowDataFields implements Serializable {

    private static final long serialVersionUID = 1L;

    /** How to pull a value out of RowData, resolved from the column's logical type. */
    public enum Kind {
        STRING, INT, LONG, TIMESTAMP, BOOLEAN, OTHER
    }

    public record Field(int position, Kind kind, int precision) implements Serializable {
        private static final long serialVersionUID = 1L;
    }

    @SuppressWarnings("serial") // HashMap and the record values are all serializable
    private final Map<String, Field> byName;

    private RowDataFields(Map<String, Field> byName) {
        this.byName = byName;
    }

    public static RowDataFields of(RowType projected) {
        Map<String, Field> byName = new HashMap<>();
        for (int i = 0; i < projected.getFieldCount(); i++) {
            LogicalType type = projected.getTypeAt(i);
            byName.put(projected.getFieldNames().get(i), new Field(i, kindOf(type), precisionOf(type)));
        }
        return new RowDataFields(Map.copyOf(byName));
    }

    private static Kind kindOf(LogicalType type) {
        return switch (type.getTypeRoot()) {
            case CHAR, VARCHAR -> Kind.STRING;
            case INTEGER, DATE -> Kind.INT;
            case BIGINT -> Kind.LONG;
            case TIMESTAMP_WITHOUT_TIME_ZONE, TIMESTAMP_WITH_LOCAL_TIME_ZONE, TIMESTAMP_WITH_TIME_ZONE ->
                    Kind.TIMESTAMP;
            case BOOLEAN -> Kind.BOOLEAN;
            default -> Kind.OTHER;
        };
    }

    /**
     * {@code LogicalTypeChecks}, not a cast. The two timestamp roots are two <i>classes</i> —
     * {@link org.apache.flink.table.types.logical.TimestampType} and
     * {@code LocalZonedTimestampType} — so casting both to the first throws
     * {@code ClassCastException} against any table whose timestamps carry a zone. Which is
     * every table here: Spark's {@code TIMESTAMP} maps to Iceberg {@code timestamptz}, so the
     * columns {@link com.rmtronics.edr.common.Tables} declares as {@code TIMESTAMP} arrive as
     * {@code TIMESTAMP(6) WITH LOCAL TIME ZONE}. Hit live 2026-08-07 on the first cluster run.
     */
    private static int precisionOf(LogicalType type) {
        return switch (type.getTypeRoot()) {
            case TIMESTAMP_WITHOUT_TIME_ZONE, TIMESTAMP_WITH_LOCAL_TIME_ZONE, TIMESTAMP_WITH_TIME_ZONE ->
                    LogicalTypeChecks.getPrecision(type);
            default -> 0;
        };
    }

    /** Null for a column the projection left out — the normal case for an unreferenced field. */
    public Field field(String name) {
        return byName.get(name);
    }

    /**
     * @throws IllegalStateException if the column is absent; use for the columns every run
     *                               projects unconditionally, where absence is a bug in the
     *                               projection rather than a rule declining to read a field
     */
    public Field required(String name) {
        Field field = byName.get(name);
        if (field == null) {
            throw new IllegalStateException(
                    name + " is not in the projected schema; ScanProjection.KEY_COLUMNS guarantees it");
        }
        return field;
    }
}
