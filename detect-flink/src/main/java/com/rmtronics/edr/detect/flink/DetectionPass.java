package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.common.EventView;
import com.rmtronics.edr.detect.core.EventDedup;
import com.rmtronics.edr.detect.core.Ruleset;
import com.rmtronics.edr.detect.core.SensorWindows;
import com.rmtronics.edr.rules.engine.DetectionRecord;
import com.rmtronics.edr.rules.engine.FusedDetector;
import org.apache.flink.api.common.accumulators.LongCounter;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapPartitionFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.Collector;

import java.util.Iterator;

/**
 * The fused pass, as it runs on one TaskManager over one partition.
 *
 * <p>The partition arrives hash-partitioned by {@code sensor_id} and locally sorted by
 * {@code (sensor_id, event_timestamp, event_unique_id)} — see {@link ScanOrder}. Everything
 * below rides that one ordering, and it is the same code path the Spark job takes because
 * {@link SensorWindows}, {@link EventDedup} and {@link FusedDetector} are all shared:
 *
 * <ul>
 *   <li><b>Grouping</b> is a scan for consecutive sensor ids — no keyBy, no second shuffle.
 *   <li><b>Deduplication</b> is a comparison with the previous row, exact because the third
 *       sort key makes copies adjacent.
 *   <li><b>Completeness</b> follows from the hash partitioning: every event of a sensor is in
 *       this partition and in this window, so the detector's per-sensor state is the whole
 *       truth for that sensor and no cross-partition merge step exists to get wrong.
 * </ul>
 *
 * <p>The {@code Iterable} handed in is a live stream over the partition, not a collection:
 * {@code MapPartitionOperator} feeds it through a bounded handover queue and blocks the
 * upstream when it fills. So nothing accumulates here either — the only state alive at any
 * moment is the detector's partial matches for the sensor being processed.
 */
final class DetectionPass extends RichMapPartitionFunction<RowData, RowData> {

    private static final long serialVersionUID = 1L;

    private final Ruleset ruleset;
    private final RowDataFields fields;
    private final DetectionRows rows;

    private transient LongCounter eventsScanned;
    private transient LongCounter eventsExamined;
    private transient LongCounter partialsDropped;
    private transient LongCounter duplicatesDropped;
    private transient LongCounter candidates;

    DetectionPass(Ruleset ruleset, RowDataFields fields, DetectionRows rows) {
        this.ruleset = ruleset;
        this.fields = fields;
        this.rows = rows;
    }

    @Override
    public void open(OpenContext context) {
        eventsScanned = getRuntimeContext().getLongCounter(Counters.EVENTS_SCANNED);
        eventsExamined = getRuntimeContext().getLongCounter(Counters.EVENTS_EXAMINED);
        partialsDropped = getRuntimeContext().getLongCounter(Counters.PARTIALS_DROPPED);
        duplicatesDropped = getRuntimeContext().getLongCounter(Counters.DUPLICATES_DROPPED);
        candidates = getRuntimeContext().getLongCounter(Counters.CANDIDATES);
    }

    @Override
    public void mapPartition(Iterable<RowData> partition, Collector<RowData> out) {
        FusedDetector detector = ruleset.detector();

        Iterator<RowData> source = partition.iterator();
        Iterator<EventView> events = new Iterator<>() {
            @Override
            public boolean hasNext() {
                return source.hasNext();
            }

            @Override
            public EventView next() {
                // counted here rather than after dedup: this is rows read out of the table,
                // which is what edr.rule_runs.events_scanned means and what makes the number
                // comparable with the Spark run's
                eventsScanned.add(1L);
                return new RowDataEventView(source.next(), fields);
            }
        };

        SensorWindows<EventView> windows = new SensorWindows<>(
                EventDedup.deduplicate(events, duplicatesDropped::add), EventView::sensorId);

        while (windows.hasNext()) {
            FusedDetector.Result result = detector.detectForSensor(windows.next());
            eventsExamined.add(result.eventsExamined());
            partialsDropped.add(result.partialsDropped());
            for (DetectionRecord detection : result.detections()) {
                candidates.add(1L);
                out.collect(rows.detection(detection));
            }
        }
    }
}
