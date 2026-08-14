package com.rmtronics.edr.detect.flink;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.MapPartitionFunction;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.Collector;

/**
 * Removes detections a previous run already reported — Spark's {@code left_anti} join,
 * written out, because the DataStream API has no relational algebra to borrow.
 *
 * <p>Overlapping 72h windows mean two consecutive daily runs legitimately re-derive the same
 * chain, and a backfill re-derives chains that newer runs already wrote. The deterministic
 * {@code detection_id} makes "already reported" an equality test rather than a heuristic, so
 * the join is a group-by on that one column: union the candidates with the ids already in
 * {@code edr.detections}, key by {@code detection_id}, and emit a candidate only if nothing
 * in its group says it has been seen.
 *
 * <p>The two sides are unioned into one stream rather than {@code connect}ed so that the
 * whole thing is one keyed group operation instead of a two-input function with per-key state
 * and an end-of-key timer. The cost is that a reported id has to be widened to the detections
 * row shape; the benefit is that no keyed state, no serializer wiring and no batch-mode timer
 * semantics sit between this job and a correct answer. A group here holds at most two records,
 * so the fact that a keyed {@code mapPartition} materialises its group — the reason
 * {@link ScanOrder} deliberately avoids it for the main pass — costs nothing at this stage.
 *
 * <p>Cost in shuffles is one, which is exactly what Spark's {@code left_anti} also spends.
 * The difference between the engines here is authorship, not work.
 */
final class AntiJoin {

    /** Column positions in {@code edr.detections}, per the DDL. */
    private static final int DETECTION_ID = 0;
    private static final int RULE_ID = 1;
    private static final int WIDTH = 14;

    /**
     * Widens a {@code detection_id}-only row from {@code edr.detections} into the detections
     * row shape, leaving every other column null. {@code rule_id} is {@code NOT NULL} for a
     * real detection, so its nullness is what distinguishes a marker from a candidate — a
     * discriminator the table's own constraints guarantee rather than one this class invents.
     */
    static final class AsMarker implements MapFunction<RowData, RowData> {

        private static final long serialVersionUID = 1L;

        @Override
        public RowData map(RowData reported) {
            GenericRowData marker = new GenericRowData(WIDTH);
            marker.setField(DETECTION_ID, reported.getString(0));
            return marker;
        }
    }

    static final class DetectionId implements KeySelector<RowData, String> {

        private static final long serialVersionUID = 1L;

        @Override
        public String getKey(RowData row) {
            return row.getString(DETECTION_ID).toString();
        }
    }

    /** Emits the candidates in a group only when the group carries no already-reported marker. */
    static final class Fresh implements MapPartitionFunction<RowData, RowData> {

        private static final long serialVersionUID = 1L;

        @Override
        public void mapPartition(Iterable<RowData> group, Collector<RowData> out) {
            RowData candidate = null;
            boolean reported = false;
            for (RowData row : group) {
                if (row.isNullAt(RULE_ID)) {
                    reported = true;
                } else {
                    candidate = row;
                }
            }
            // the group is drained either way: an early exit would leave the decision
            // depending on which side of the union happened to arrive first
            if (!reported && candidate != null) {
                out.collect(candidate);
            }
        }
    }

    private AntiJoin() {
    }
}
