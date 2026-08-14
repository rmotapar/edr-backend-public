package com.rmtronics.edr.detect;

import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerTaskEnd;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Counts rows actually read from the table, keyed by partition so a retried task replaces
 * its earlier attempt instead of adding to it.
 *
 * <p>This exists because a {@code LongAccumulator} incremented inside the detection pass
 * gets it wrong: Spark replays failed and speculative task attempts, and each attempt adds
 * again. Measured 2026-08-06 on a 100 M-event corpus, a run whose tasks retried reported
 * 134,613,958 events scanned against a window holding roughly 67 M — very nearly double —
 * while a clean run on the same data reported an accurate 91 M. An audit number that is
 * only wrong when the run misbehaved is worse than no number at all, because the reader
 * has no way to tell the two apart.
 *
 * <p>{@code inputMetrics.recordsRead} is non-zero only for tasks that read a data source,
 * so shuffle and result stages contribute nothing and no filtering by stage is needed.
 * Read {@link #rowsRead()} immediately after the action that materialises the scan: later
 * actions (the anti-join reads the detections table) would otherwise be folded in.
 */
final class ScanCounter extends SparkListener {

    /** (stageId, partitionId) → rows read by the most recent attempt of that partition. */
    private final Map<Long, Long> byPartition = new ConcurrentHashMap<>();

    @Override
    public void onTaskEnd(SparkListenerTaskEnd taskEnd) {
        if (taskEnd.taskMetrics() == null) {
            return;
        }
        long rows = taskEnd.taskMetrics().inputMetrics().recordsRead();
        if (rows <= 0) {
            return;
        }
        long key = (((long) taskEnd.stageId()) << 32) | (taskEnd.taskInfo().index() & 0xffffffffL);
        // put, not merge: the latest attempt of a partition is the truth about that partition
        byPartition.put(key, rows);
    }

    long rowsRead() {
        return byPartition.values().stream().mapToLong(Long::longValue).sum();
    }
}
