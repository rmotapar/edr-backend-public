package com.rmtronics.edr.detect.flink;

import org.apache.flink.api.common.accumulators.LongCounter;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.table.data.RowData;

/**
 * The numbers a run reports about itself, and the one place their names are spelled.
 *
 * <p>They are Flink accumulators, collected from the {@code JobExecutionResult} once the job
 * has finished. <b>The equivalent number on the Spark side had to be taken away from an
 * accumulator</b> and derived from input metrics instead: Spark replays failed and speculative
 * task attempts and each attempt adds again, so a run whose tasks retried reported 134,613,958
 * events scanned against a window holding roughly 67 M — wrong precisely when the run
 * misbehaved, which is worse than no number at all.
 *
 * <p>Flink reports accumulators only from task attempts that <i>finished</i>, so a failed
 * attempt's contribution never reaches the JobMaster and the same double count should not
 * arise. "Should not" is not evidence: that claim is asserted by forcing a task failure in
 * {@code DetectionJobIT#countsSurviveATaskFailure} rather than assumed, and if it ever stops
 * holding, {@code events_scanned} moves to the source operator's {@code numRecordsOut} the way
 * {@code ScanCounter} moved to Spark's input metrics.
 */
final class Counters {

    /** Rows read out of {@code edr.events} — what {@code edr.rule_runs.events_scanned} means. */
    static final String EVENTS_SCANNED = "events_scanned";

    /** Rows the detector actually walked, i.e. after duplicates were removed. */
    static final String EVENTS_EXAMINED = "events_examined";

    /** Chains discarded by the per-rule cap; non-zero means a rule was too loose. */
    static final String PARTIALS_DROPPED = "partials_dropped";

    /** Exact duplicate events collapsed by the pass — {@code events_duplicates_dropped}. */
    static final String DUPLICATES_DROPPED = "duplicates_dropped";

    /**
     * Detections derived by this run, before the anti-join removes what was already reported.
     * Not a column of its own: {@code detections_deduped} is this minus
     * {@link #DETECTIONS_WRITTEN}, which is the number a reader actually wants.
     */
    static final String CANDIDATES = "candidates";

    /** Detections that survived the anti-join and were handed to the sink. */
    static final String DETECTIONS_WRITTEN = "detections_written";

    /**
     * Counts what reaches the sink.
     *
     * <p>A pass-through map rather than a number taken from the sink, because the sink's own
     * metrics are per-subtask and per-attempt; this is the count the audit row claims, so it
     * is counted where the audit row's other numbers are counted.
     */
    static final class Written extends RichMapFunction<RowData, RowData> {

        private static final long serialVersionUID = 1L;

        private transient LongCounter written;

        @Override
        public void open(OpenContext context) {
            written = getRuntimeContext().getLongCounter(DETECTIONS_WRITTEN);
        }

        @Override
        public RowData map(RowData row) {
            written.add(1L);
            return row;
        }
    }

    private Counters() {
    }
}
