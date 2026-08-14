package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.detect.core.ScanProjection;
import com.rmtronics.edr.detect.core.ScanWindow;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.source.IcebergSource;
import org.apache.flink.table.data.RowData;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * What the run is allowed to read, expressed to Iceberg.
 *
 * <p>All three of the design's read-side claims are made here, and all three are the same
 * claims {@code detect-spark} makes through Spark's SQL surface — which is the point, because
 * the pruning is a property of the table layout rather than of the engine reading it.
 *
 * <ul>
 *   <li><b>Snapshot pinning.</b> Ingest never stops. Without a pin, a retried split — or
 *       simply the anti-join reading a table a second time — would see rows the first pass did
 *       not, and "run it again and get the same answer" would quietly stop being true.
 *   <li><b>Partition pruning.</b> A half-open range on {@code event_timestamp} plus an
 *       {@code in} on {@code event_class} resolves against
 *       {@code PARTITIONED BY (days(event_timestamp), event_class)}, so the run opens three
 *       day-partitions out of the ninety the table retains, and only the classes some rule
 *       can match.
 *   <li><b>Column pruning.</b> The projection is derived from the ruleset by
 *       {@link ScanProjection}, never maintained by hand — a hand-maintained list goes stale
 *       and quietly over-reads forever.
 * </ul>
 *
 * <p>Flink reaches Iceberg through the Java API rather than SQL, so the pin is an explicit
 * {@code useSnapshotId} instead of Spark's {@code versionAsOf} option, and the filters are
 * Iceberg {@link Expression}s instead of a {@code WHERE} clause the planner has to push down.
 * Same plan, fewer layers between intent and manifest.
 */
public final class EventsScan {

    private static final long MICROS_PER_SECOND = 1_000_000L;
    private static final long NANOS_PER_MICRO = 1_000L;

    static final String EVENT_CLASS = "event_class";

    /**
     * The columns the scan reads: everything the ruleset references, <b>plus
     * {@code event_class}</b>.
     *
     * <p>No rule reads {@code event_class} — the rules name event <i>types</i>, and the class
     * is how those map onto partitions — so {@link ScanProjection} rightly leaves it out. But
     * Iceberg binds the expressions handed to {@code filters()} against the <b>projected</b>
     * schema, not the table's, so filtering on a column the projection dropped fails the split
     * at read time with {@code Cannot find field 'event_class'}. Spark never showed this
     * because its {@code where} is applied before its {@code select}.
     *
     * <p>The extra column is close to free — it is low-cardinality and dictionary-encoded —
     * and this is the single place the scan's column list is decided, so the source's
     * projection and the {@link RowDataFields} index built from it cannot drift apart. They
     * are positional against each other; if they disagreed, every field would read the wrong
     * column and the run would produce confident nonsense rather than an error.
     */
    public static Schema scanSchema(Schema tableSchema, ScanProjection projection) {
        List<String> columns = new ArrayList<>(projection.columns());
        if (!columns.contains(EVENT_CLASS)) {
            columns.add(EVENT_CLASS);
        }
        return tableSchema.select(columns);
    }

    /**
     * @param scanSchema from {@link #scanSchema}, so the projection the source reads is the
     *                   same one the row adapter indexes
     */
    public static IcebergSource<RowData> source(TableLoader loader, Schema scanSchema,
                                                ScanWindow window, ScanProjection projection,
                                                Long snapshotId) {
        IcebergSource.Builder<RowData> builder = IcebergSource.forRowData()
                .tableLoader(loader)
                .project(scanSchema)
                .filters(filters(window, projection))
                // bounded: this is a batch run over a fixed window, not a tail of the table
                .streaming(false);
        if (snapshotId != null) {
            builder.useSnapshotId(snapshotId);
        }
        return builder.build();
    }

    static List<Expression> filters(ScanWindow window, ScanProjection projection) {
        List<Expression> filters = new ArrayList<>(3);
        filters.add(Expressions.greaterThanOrEqual(Fields.EVENT_TIMESTAMP, micros(window.startInclusive())));
        filters.add(Expressions.lessThan(Fields.EVENT_TIMESTAMP, micros(window.endExclusive())));
        filters.add(Expressions.in(EVENT_CLASS, projection.eventClasses()));
        return filters;
    }

    /**
     * Iceberg compares a {@code timestamp} column against microseconds since the epoch. Off
     * by 10³ this silently reads an empty window or the whole table rather than failing, so
     * the conversion is explicit and tested rather than inlined at the call site.
     */
    static long micros(Instant instant) {
        return Math.addExact(
                Math.multiplyExact(instant.getEpochSecond(), MICROS_PER_SECOND),
                instant.getNano() / NANOS_PER_MICRO);
    }

    private EventsScan() {
    }
}
