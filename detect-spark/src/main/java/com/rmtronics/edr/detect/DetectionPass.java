package com.rmtronics.edr.detect;

import com.rmtronics.edr.common.EventView;
import com.rmtronics.edr.detect.core.EventDedup;
import com.rmtronics.edr.detect.core.Ruleset;
import com.rmtronics.edr.detect.core.SensorWindows;
import com.rmtronics.edr.rules.engine.DetectionRecord;
import com.rmtronics.edr.rules.engine.FusedDetector;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.util.LongAccumulator;

import java.sql.Date;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

/**
 * The fused pass, as it runs on one executor over one partition.
 *
 * <p>The partition arrives hash-partitioned by {@code sensor_id} and locally sorted by
 * {@code (sensor_id, event_timestamp, event_unique_id)}. Everything below rides that one
 * ordering:
 *
 * <ul>
 *   <li><b>Grouping</b> is a scan for consecutive sensor ids — no map, no second shuffle.
 *   <li><b>Deduplication</b> is a comparison with the previous row. Duplicates from the
 *       at-least-once ingest path are copies of the same event, so they share sensor and
 *       timestamp as well as {@code event_unique_id}; the third sort key therefore makes
 *       them adjacent, and exact dedup costs one string compare and zero memory. The
 *       obvious {@code dropDuplicates("event_unique_id")} is exact too — and buys a second
 *       full shuffle of the corpus to learn something this sort already told us.
 *   <li><b>Completeness</b> follows from the hash partitioning: every event of a sensor is
 *       in this partition and in this one window, so the detector's per-sensor state and
 *       its per-call dedup of anchors are the whole truth for that sensor, and no
 *       cross-partition merge step exists to get wrong.
 * </ul>
 *
 * <p>Output is produced lazily, one sensor at a time, so a partition holds one sensor's
 * partial matches and one sensor's detections — never the partition's worth of either.
 */
final class DetectionPass implements FlatMapFunction<Iterator<Row>, Row> {

    private static final long serialVersionUID = 1L;

    private final Ruleset ruleset;
    /** A List.copyOf result, which is serializable; only the declared interface type is not. */
    @SuppressWarnings("serial")
    private final List<String> columns;
    private final String runId;
    private final Long snapshotId;
    private final Date reportDate;
    private final Timestamp detectedAt;
    private final LongAccumulator eventsExamined;
    private final LongAccumulator partialsDropped;
    private final LongAccumulator duplicatesDropped;

    DetectionPass(Ruleset ruleset, List<String> columns, String runId, Long snapshotId,
                  Date reportDate, Timestamp detectedAt, LongAccumulator eventsExamined,
                  LongAccumulator partialsDropped, LongAccumulator duplicatesDropped) {
        this.ruleset = ruleset;
        this.columns = List.copyOf(columns);
        this.runId = runId;
        this.snapshotId = snapshotId;
        this.reportDate = reportDate;
        this.detectedAt = detectedAt;
        this.eventsExamined = eventsExamined;
        this.partialsDropped = partialsDropped;
        this.duplicatesDropped = duplicatesDropped;
    }

    @Override
    public Iterator<Row> call(Iterator<Row> rows) {
        Map<String, Integer> index = RowEventView.columnIndex(columns);
        FusedDetector detector = ruleset.detector();

        Iterator<EventView> events = new Iterator<>() {
            @Override
            public boolean hasNext() {
                return rows.hasNext();
            }

            @Override
            public EventView next() {
                return new RowEventView(rows.next(), index);
            }
        };

        SensorWindows<EventView> windows = new SensorWindows<>(
                EventDedup.deduplicate(events, duplicatesDropped::add), EventView::sensorId);

        return new Iterator<>() {

            private Iterator<Row> pending = Collections.emptyIterator();

            /** Pulls sensors until one yields detections, or the partition is done. */
            private boolean advance() {
                while (!pending.hasNext() && windows.hasNext()) {
                    FusedDetector.Result result = detector.detectForSensor(windows.next());
                    eventsExamined.add(result.eventsExamined());
                    partialsDropped.add(result.partialsDropped());
                    pending = toRows(result.detections()).iterator();
                }
                return pending.hasNext();
            }

            @Override
            public boolean hasNext() {
                return advance();
            }

            @Override
            public Row next() {
                if (!advance()) {
                    throw new NoSuchElementException("partition exhausted");
                }
                return pending.next();
            }
        };
    }

    private List<Row> toRows(List<DetectionRecord> detections) {
        List<Row> rows = new ArrayList<>(detections.size());
        for (DetectionRecord detection : detections) {
            rows.add(toRow(detection));
        }
        return rows;
    }

    /** Column order is {@link Schemas#DETECTIONS}, which is the DDL's order. */
    Row toRow(DetectionRecord detection) {
        // An ARRAY column must reach the Row encoder as a Scala Seq, not a java.util.List:
        // the generated encoder casts straight to scala.collection.Seq and a Java list dies
        // with ClassCastException inside the executor, naming an unrelated column in the
        // error. Hit live 2026-08-06.
        List<Row> matched = new ArrayList<>(detection.matchedEvents().size());
        for (DetectionRecord.MatchedEvent event : detection.matchedEvents()) {
            matched.add(RowFactory.create(
                    event.step(), event.eventUniqueId(), Timestamp.from(event.timestamp())));
        }
        scala.collection.immutable.Seq<Row> matchedSeq =
                scala.jdk.javaapi.CollectionConverters.asScala(matched).toSeq();
        return RowFactory.create(
                detection.detectionId(),
                detection.ruleId(),
                detection.ruleVersion(),
                detection.severity(),
                detection.shadow(),
                detection.customerId(),
                detection.sensorId(),
                detection.anchorEventId(),
                matchedSeq,
                detection.summary(),
                runId,
                snapshotId,
                reportDate,
                detectedAt);
    }
}
