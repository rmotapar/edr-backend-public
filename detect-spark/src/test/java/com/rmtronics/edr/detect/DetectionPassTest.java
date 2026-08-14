package com.rmtronics.edr.detect;

import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.detect.core.Ruleset;
import com.rmtronics.edr.detect.core.ScanProjection;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.util.LongAccumulator;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.sql.Date;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The pass end-to-end, minus Spark: the same rows a sorted partition would deliver, fed
 * through the same code the executor runs. A SparkSession would test the planner, which
 * is not the part that can be wrong here.
 */
class DetectionPassTest {

    private static final Instant T0 = Instant.parse("2026-08-05T09:00:00Z");
    private static final LocalDate REPORT_DATE = LocalDate.of(2026, 8, 5);

    private static final Ruleset RULESET = Ruleset.compile(Path.of("..", "rules"), 10_000);
    private static final List<String> COLUMNS =
            ScanProjection.forRules(RULESET.activeRules()).columns();

    // detection column positions, per Schemas.DETECTIONS
    private static final int DETECTION_ID = 0;
    private static final int RULE_ID = 1;
    private static final int SENSOR_ID = 6;
    private static final int MATCHED_EVENTS = 8;
    private static final int RUN_ID = 10;
    private static final int SNAPSHOT_ID = 11;
    private static final int REPORT_DATE_COLUMN = 12;

    private LongAccumulator examined;
    private LongAccumulator partials;
    private LongAccumulator duplicates;

    private DetectionPass pass() {
        examined = new LongAccumulator();
        partials = new LongAccumulator();
        duplicates = new LongAccumulator();
        return new DetectionPass(RULESET, COLUMNS, "detect-2026-08-05", 42L,
                Date.valueOf(REPORT_DATE), Timestamp.from(T0), examined, partials, duplicates);
    }

    /** Builds a row exactly as wide, and in exactly the order, the projection selects. */
    private static Row row(String sensorId, long secondsAfterT0, String eventUniqueId,
                           String eventName, Map<String, Object> fields) {
        Map<String, Object> values = new HashMap<>(fields);
        values.put(Fields.CUSTOMER_ID, "cust-1");
        values.put(Fields.SENSOR_ID, sensorId);
        values.put(Fields.EVENT_UNIQUE_ID, eventUniqueId);
        values.put(Fields.EVENT_NAME, eventName);
        values.put(Fields.EVENT_TIMESTAMP, Timestamp.from(T0.plusSeconds(secondsAfterT0)));

        Object[] cells = new Object[COLUMNS.size()];
        for (int i = 0; i < COLUMNS.size(); i++) {
            cells[i] = values.get(COLUMNS.get(i));
        }
        return RowFactory.create(cells);
    }

    private static Row zoneIdentifierDeletion(String sensorId, long at, String id) {
        return row(sensorId, at, id, "FileDelete",
                Map.of(Fields.TARGET_FILE, "C:\\Downloads\\invoice.xls:Zone.Identifier"));
    }

    private static List<Row> collect(Iterator<Row> rows) {
        List<Row> out = new ArrayList<>();
        rows.forEachRemaining(out::add);
        return out;
    }

    /** Two sensors interleaved the way the sort delivers them, plus one duplicated event. */
    private static List<Row> partition() {
        return List.of(
                zoneIdentifierDeletion("sensor-a", 0, "evt-1"),
                zoneIdentifierDeletion("sensor-a", 0, "evt-1"),
                row("sensor-b", 0, "evt-3", "ProcessStart",
                        Map.of(Fields.EXECUTABLE_FILE_NAME, "svchost.exe", Fields.PROCESS_ID, 900L)),
                row("sensor-b", 5, "evt-4", "ProcessStart",
                        Map.of(Fields.EXECUTABLE_FILE_NAME, "winword.exe",
                                Fields.PROCESS_ID, 4400L, Fields.PARENT_PROCESS_ID, 900L)));
    }

    @Test
    void detectsAcrossEverySensorInThePartition() {
        List<Row> detections = collect(pass().call(partition().iterator()));

        assertEquals(List.of("R-0001", "R-0002"),
                detections.stream().map(row -> row.getString(RULE_ID)).sorted().toList());
        assertEquals(List.of("sensor-a", "sensor-b"),
                detections.stream().map(row -> row.getString(SENSOR_ID)).sorted().toList());
    }

    @Test
    void countsWhatTheRunReports() {
        collect(pass().call(partition().iterator()));

        assertEquals(3, examined.value(), "the duplicate must not be examined twice");
        assertEquals(1, duplicates.value());
        assertEquals(0, partials.value());
    }

    @Test
    void stampsEveryDetectionWithItsProvenance() {
        Row detection = collect(pass().call(partition().iterator())).get(0);

        assertEquals("detect-2026-08-05", detection.getString(RUN_ID));
        assertEquals(42L, detection.getLong(SNAPSHOT_ID));
        assertEquals(Date.valueOf(REPORT_DATE), detection.get(REPORT_DATE_COLUMN));
    }

    @Test
    void carriesTheMatchedEventIdsAnAnalystNeeds() {
        Row officeDetection = collect(pass().call(partition().iterator())).stream()
                .filter(row -> "R-0002".equals(row.getString(RULE_ID)))
                .findFirst()
                .orElseThrow();

        // a Scala Seq, which is the only thing the Row encoder accepts for an ARRAY column —
        // handing it a java.util.List fails inside the executor, not here
        @SuppressWarnings("unchecked")
        scala.collection.immutable.Seq<Row> matched =
                (scala.collection.immutable.Seq<Row>) officeDetection.get(MATCHED_EVENTS);
        List<Row> asJava = scala.jdk.javaapi.CollectionConverters.asJava(matched);

        assertEquals(List.of("evt-3", "evt-4"),
                asJava.stream().map(row -> row.getString(1)).toList());
    }

    @Test
    void rerunningTheSamePartitionProducesTheSameDetectionIds() {
        // the property the anti-join depends on: identity is derived, not generated
        List<Row> first = collect(pass().call(partition().iterator()));
        List<Row> second = collect(pass().call(partition().iterator()));

        assertEquals(first.stream().map(row -> row.getString(DETECTION_ID)).toList(),
                second.stream().map(row -> row.getString(DETECTION_ID)).toList());
    }

    @Test
    void anEmptyPartitionProducesNothing() {
        assertEquals(List.of(), collect(pass().call(List.<Row>of().iterator())));
        assertEquals(0, examined.value());
    }

    @Test
    void outputIsProducedLazilySoOneSensorIsHeldAtATime() {
        Iterator<Row> detections = pass().call(partition().iterator());

        detections.next();
        // only sensor-a has been walked; sensor-b's events are still in the source iterator
        assertEquals(1, examined.value());
    }
}
