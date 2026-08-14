package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.detect.core.Ruleset;
import org.apache.flink.api.common.operators.Order;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.operators.MapPartitionOperator;
import org.apache.flink.table.data.RowData;

/**
 * The job graph, with no sources and no sinks — so it can be run over a hand-built corpus in
 * a MiniCluster test instead of only against a live catalog.
 *
 * <p>Everything that could be wrong about this job's <i>shape</i> is here: the shuffle key,
 * the sort order, whether the pass streams or buffers, and whether the anti-join drops the
 * right rows. What is left in {@link DetectionJob} is Iceberg wiring, which is library code.
 */
final class DetectionGraph {

    /**
     * One shuffle, one sort, one pass.
     *
     * <p>{@code partitionCustom} is the run's only network shuffle; the {@code sortPartition}
     * after it is an external, spilling sort — Flink's {@code PushSorter} — and the
     * {@code mapPartition} after that is a streaming iterator over the sorted partition, fed
     * through a bounded handover queue. That is Spark's
     * {@code repartition().sortWithinPartitions().mapPartitions()}, operator for operator.
     *
     * <p>The {@code fullWindowPartition()} call is local, not a shuffle: it scopes the sort to
     * "everything in this subtask". See {@link ScanOrder} for why this path must stay
     * non-keyed.
     *
     * <p>The pass uses Flink's {@link MapPartitionOperator} directly instead of the public
     * {@code fullWindowPartition().mapPartition()} wrapper. The wrapper unconditionally calls
     * {@code disableChaining()}, which materialised the entire sorted corpus a second time —
     * 8.42 GB for 27.7 M rows in the measured baseline. Here the pass is the tail of the sort
     * chain, and its output immediately crosses the keyed anti-join shuffle, so its separate
     * UDF thread cannot call a downstream chained operator.
     */
    static DataStream<RowData> detect(DataStream<RowData> events, RowDataFields fields,
                                      Ruleset ruleset, DetectionRows rows,
                                      TypeInformation<RowData> detectionType) {
        SingleOutputStreamOperator<RowData> sorted = events
                .partitionCustom(new ScanOrder.Sensor(), new ScanOrder.SensorId(fields))
                .fullWindowPartition()
                .sortPartition(new ScanOrder.SortKey(fields), Order.ASCENDING)
                .name("sort-sensor-time-uid")
                .uid("sort");

        return sorted
                .transform(
                        "fused-detection",
                        detectionType,
                        new MapPartitionOperator<>(new DetectionPass(ruleset, fields, rows)))
                // RowData is an interface, so the type extractor would fall back to Kryo —
                // which serialises badly and disagrees with what the sink expects
                .setParallelism(sorted.getParallelism())
                .uid("detect");
    }

    /**
     * Drops candidates a previous run already reported. See {@link AntiJoin} for why this is
     * a union and a keyed group rather than a two-input join.
     *
     * @param reportedIds single-column rows of {@code detection_id} from {@code edr.detections}
     */
    static DataStream<RowData> antiJoin(DataStream<RowData> candidates, DataStream<RowData> reportedIds,
                                        TypeInformation<RowData> detectionType) {
        DataStream<RowData> markers = reportedIds
                .map(new AntiJoin.AsMarker())
                .returns(detectionType)
                // stays at the source's width rather than the job's. Widening a marker is a
                // per-record map with no reason to be anywhere else, and fanning it out to the
                // corpus parallelism would insert a rebalance for no work.
                .setParallelism(reportedIds.getParallelism())
                .name("as-marker")
                .uid("marker");

        return candidates.union(markers)
                .keyBy(new AntiJoin.DetectionId())
                .fullWindowPartition()
                .mapPartition(new AntiJoin.Fresh())
                .returns(detectionType)
                .name("anti-join-already-reported")
                .uid("anti-join");
    }

    private DetectionGraph() {
    }
}
