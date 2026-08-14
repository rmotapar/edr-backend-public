package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.detect.core.ScanWindow;
import org.apache.flink.table.data.RowData;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.source.IcebergSource;

import java.util.List;

/**
 * The right-hand side of the anti-join: the {@code detection_id}s already in
 * {@code edr.detections} that this run could legitimately re-derive.
 *
 * <p>Consecutive daily runs overlap by 48h and legitimately re-derive each other's chains, so
 * the lookback matches the window overlap exactly. It is deliberately <b>unbounded
 * forwards</b>: backfilling an old date after newer ones have already run is a normal
 * operation, and it must not duplicate what those runs wrote.
 *
 * <p>One column and one partition predicate, so this reads manifest metadata and a single
 * narrow column rather than the detections table — {@code edr.detections} is
 * {@code PARTITIONED BY (report_date)}, which is what makes the lower bound a partition
 * filter instead of a row filter.
 *
 * <p>Unpinned on purpose, matching the Spark job: this job's own writes land after the read,
 * so there is nothing for a pin to protect against.
 */
final class ReportedScan {

    static final String DETECTION_ID = "detection_id";
    static final String REPORT_DATE = "report_date";

    /**
     * What this scan reads: the id it is here for, <b>plus the column it filters on</b>.
     *
     * <p>Iceberg binds the expressions given to {@code filters()} against the projected
     * schema, so a predicate on a column the projection dropped fails the split at read time
     * with {@code Cannot find field 'report_date'} — the same trap as
     * {@link EventsScan#scanSchema}, and worth stating twice because it caught this code
     * twice. Every filtered column must be projected, however little the job wants its value.
     *
     * <p>{@code detection_id} stays first: {@code Schema.select} preserves the <i>table's</i>
     * field order, and {@link AntiJoin.AsMarker} reads position 0.
     */
    static Schema scanSchema(Schema tableSchema) {
        return tableSchema.select(DETECTION_ID, REPORT_DATE);
    }

    /**
     * @param tableSchema the live schema; the projection is selected out of it rather than
     *                    hand-built, because an Iceberg {@link Schema} carries field <i>ids</i>
     *                    and a hand-written id that disagrees with the table reads the wrong
     *                    column instead of failing
     */
    static IcebergSource<RowData> source(TableLoader loader, Schema tableSchema, ScanWindow window) {
        return IcebergSource.forRowData()
                .tableLoader(loader)
                .project(scanSchema(tableSchema))
                // Iceberg carries a DATE as days since the epoch, which is also how Flink and
                // Spark carry it — the three agree, so no conversion beyond toEpochDay
                .filters(List.of(filter(window)))
                .streaming(false)
                .build();
    }

    static org.apache.iceberg.expressions.Expression filter(ScanWindow window) {
        // Iceberg carries a DATE as days since the epoch, which is also how Flink and Spark
        // carry it — the three agree, so no conversion beyond toEpochDay
        return Expressions.greaterThanOrEqual(
                REPORT_DATE, (int) window.earliestOverlappingReportDate().toEpochDay());
    }

    private ReportedScan() {
    }
}
