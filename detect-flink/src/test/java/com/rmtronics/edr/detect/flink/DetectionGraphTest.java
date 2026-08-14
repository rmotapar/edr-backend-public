package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.detect.core.Ruleset;
import com.rmtronics.edr.detect.core.ScanProjection;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The topology, executed. A MiniCluster runs a real JobManager and TaskManager inside this
 * JVM, so the shuffle, the external sort and the streaming pass are genuinely scheduled
 * rather than asserted about — which is the only way to test properties that exist only once
 * records have crossed a network boundary and a serializer.
 *
 * <p>Iceberg is deliberately absent: the source and the sink are library code, and swapping
 * them for an in-memory collection is what lets these tests run in seconds without a catalog.
 * What is under test is everything between them, which is everything this module wrote.
 */
class DetectionGraphTest {

    @RegisterExtension
    static final MiniClusterExtension CLUSTER = new MiniClusterExtension(
            new MiniClusterResourceConfiguration.Builder()
                    // more than one of each, so the shuffle is a real shuffle and a sensor
                    // split across partitions would show up as a missed detection
                    .setNumberTaskManagers(2)
                    .setNumberSlotsPerTaskManager(2)
                    .build());

    private static final Instant T0 = Instant.parse("2026-08-05T09:00:00Z");
    private static final LocalDate REPORT_DATE = LocalDate.of(2026, 8, 5);

    private static final Ruleset RULESET = Ruleset.compile(Path.of("..", "rules"), 10_000);
    private static final ScanProjection PROJECTION = ScanProjection.forRules(RULESET.activeRules());
    private static final RowType EVENTS = EventsTable.projected(PROJECTION.columns());
    private static final RowType DETECTIONS = DetectionsTable.ROW_TYPE;

    // detection column positions, per Tables.CREATE_DETECTIONS
    private static final int DETECTION_ID = 0;
    private static final int RULE_ID = 1;
    private static final int SENSOR_ID = 6;
    private static final int ANCHOR_EVENT_ID = 7;
    private static final int MATCHED_EVENTS = 8;

    // ---- corpus ----

    private static RowData event(String sensorId, long secondsAfterT0, String id,
                                 String eventName, Map<String, Object> fields) {
        Map<String, Object> values = new HashMap<>(fields);
        values.put(Fields.CUSTOMER_ID, "cust-1");
        values.put(Fields.SENSOR_ID, sensorId);
        values.put(Fields.EVENT_UNIQUE_ID, id);
        values.put(Fields.EVENT_NAME, eventName);
        values.put(Fields.EVENT_TIMESTAMP, T0.plusSeconds(secondsAfterT0));
        return EventsTable.row(EVENTS, values);
    }

    /** R-0001: a single FileDelete of a Zone.Identifier stream. */
    private static RowData zoneIdentifierDeletion(String sensorId, long at, String id) {
        return event(sensorId, at, id, "FileDelete",
                Map.of(Fields.TARGET_FILE, "C:\\Downloads\\invoice.xls:Zone.Identifier"));
    }

    /** R-0002 step 1: svchost, whose pid the Office process must name as its parent. */
    private static RowData svchost(String sensorId, long at, String id, long pid) {
        return event(sensorId, at, id, "ProcessStart",
                Map.of(Fields.EXECUTABLE_FILE_NAME, "svchost.exe", Fields.PROCESS_ID, pid));
    }

    /** R-0002 step 2. */
    private static RowData office(String sensorId, long at, String id, long pid, long parentPid) {
        return event(sensorId, at, id, "ProcessStart",
                Map.of(Fields.EXECUTABLE_FILE_NAME, "winword.exe",
                        Fields.PROCESS_ID, pid, Fields.PARENT_PROCESS_ID, parentPid));
    }

    /** Traffic that matches no rule — the bulk of any real window. */
    private static RowData noise(String sensorId, long at, String id) {
        return event(sensorId, at, id, "ProcessStart",
                Map.of(Fields.EXECUTABLE_FILE_NAME, "chrome.exe", Fields.PROCESS_ID, 1000L + at));
    }

    // ---- running the graph ----

    // the collection sources run at parallelism 1: fromData slices its input across subtasks
    // and a subtask handed an empty slice throws. Nothing is lost — the shuffle downstream is
    // what needs the width, and it still has it.
    @SuppressWarnings("try") // CloseableIterator.close() declares InterruptedException
    private static List<RowData> run(List<RowData> corpus, List<String> alreadyReported,
                                     boolean simulateReaderReuse) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        env.setParallelism(4);

        DataStream<RowData> events =
                source(env, corpus, EVENTS, noise("sensor-sentinel", 0, "evt-sentinel"));
        if (simulateReaderReuse) {
            events = events.map(new Recycle(EVENTS)).returns(InternalTypeInfo.of(EVENTS));
        }

        DataStream<RowData> candidates = DetectionGraph.detect(
                events,
                RowDataFields.of(EVENTS),
                RULESET,
                new DetectionRows("detect-flink-test", 42L, REPORT_DATE, T0),
                InternalTypeInfo.of(DETECTIONS));

        List<RowData> reportedRows = new ArrayList<>();
        for (String id : alreadyReported) {
            GenericRowData row = new GenericRowData(1);
            row.setField(0, StringData.fromString(id));
            reportedRows.add(row);
        }
        RowType reportedType = RowType.of(DETECTIONS.getTypeAt(DETECTION_ID));
        GenericRowData reportedSentinel = new GenericRowData(1);
        reportedSentinel.setField(0, StringData.fromString("sentinel"));
        DataStream<RowData> reported = source(env, reportedRows, reportedType, reportedSentinel);

        List<RowData> out = new ArrayList<>();
        try (CloseableIterator<RowData> results =
                     DetectionGraph.antiJoin(candidates, reported, InternalTypeInfo.of(DETECTIONS))
                             .executeAndCollect()) {
            results.forEachRemaining(out::add);
        }
        return out;
    }

    private static List<RowData> run(List<RowData> corpus) throws Exception {
        return run(corpus, List.of(), false);
    }

    /**
     * A bounded source over {@code rows}, which may be empty.
     *
     * <p>Two scaffolding concerns, neither of which exists in the job. {@code fromData} slices
     * its input across subtasks and a subtask handed an empty slice throws, so these run at
     * parallelism 1 — nothing is lost, because the shuffle downstream is what needs the width.
     * And {@code fromData} cannot express an <i>empty</i> collection at all: its generator is
     * asked for element 0 regardless and fails with "Reached the end of the collection". So an
     * empty stream is a real row filtered away, rather than no rows. Production reads both
     * sides through {@code IcebergSource}, which returns an empty scan without complaint —
     * an empty detections table on the very first run is normal, not exceptional.
     */
    private static DataStream<RowData> source(StreamExecutionEnvironment env, List<RowData> rows,
                                              RowType type, RowData sentinel) {
        InternalTypeInfo<RowData> info = InternalTypeInfo.of(type);
        if (!rows.isEmpty()) {
            return env.fromData(rows, info).setParallelism(1);
        }
        return env.fromData(List.of(sentinel), info).setParallelism(1)
                .filter(row -> false)
                .returns(info)
                .setParallelism(1);
    }

    private static List<String> identities(List<RowData> detections) {
        List<String> out = new ArrayList<>();
        for (RowData row : detections) {
            out.add(row.getString(RULE_ID) + "|" + row.getString(SENSOR_ID)
                    + "|" + row.getString(ANCHOR_EVENT_ID));
        }
        Collections.sort(out);
        return out;
    }

    /**
     * Emits every record through one reused instance, the way a columnar reader does.
     *
     * <p>This is the hazard the whole design rests on: {@code FusedDetector} holds bound
     * events inside partial matches for up to the DSL's 24h hop limit, and
     * {@link RowDataEventView} is a view rather than a copy, so an aliased row would make a
     * step-1 binding silently start reading a much later event. Placing a recycler exactly
     * where Iceberg's reader sits asserts the property the production path depends on —
     * that the shuffle and the external sort between the reader and the pass hand the
     * detector fresh instances — instead of hoping it holds.
     */
    private static final class Recycle implements MapFunction<RowData, RowData> {

        private static final long serialVersionUID = 1L;

        private final RowType type;
        private transient RowData.FieldGetter[] getters;
        private transient GenericRowData reused;

        Recycle(RowType type) {
            this.type = type;
        }

        @Override
        public RowData map(RowData row) {
            if (getters == null) {
                getters = new RowData.FieldGetter[type.getFieldCount()];
                for (int i = 0; i < getters.length; i++) {
                    getters[i] = RowData.createFieldGetter(type.getTypeAt(i), i);
                }
                reused = new GenericRowData(getters.length);
            }
            // field getters, not a cast: rows arriving from a real source are BinaryRowData,
            // and the StringData they hand back is itself a view over the binary buffer — so
            // this recycles exactly as aggressively as a columnar reader does
            for (int i = 0; i < getters.length; i++) {
                reused.setField(i, getters[i].getFieldOrNull(row));
            }
            return reused;
        }
    }

    // ---- tests ----

    /**
     * The sort and pass must stay in one physical vertex. Separating them materialises the
     * entire sorted corpus a second time — 8.42 GB for 27.7 M rows in the measured baseline.
     */
    @Test
    void chainsDetectionBehindTheLocalSort() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        env.setParallelism(4);

        DataStream<RowData> candidates = DetectionGraph.detect(
                source(env,
                        List.of(zoneIdentifierDeletion("sensor-a", 0, "evt-1")),
                        EVENTS,
                        noise("sensor-sentinel", 0, "evt-sentinel")),
                RowDataFields.of(EVENTS),
                RULESET,
                new DetectionRows("detect-flink-test", 42L, REPORT_DATE, T0),
                InternalTypeInfo.of(DETECTIONS));

        RowType reportedType = RowType.of(DETECTIONS.getTypeAt(DETECTION_ID));
        GenericRowData reportedSentinel = new GenericRowData(1);
        reportedSentinel.setField(0, StringData.fromString("sentinel"));
        DataStream<RowData> reported = source(env, List.of(), reportedType, reportedSentinel);

        DetectionGraph.antiJoin(candidates, reported, InternalTypeInfo.of(DETECTIONS))
                .sinkTo(new DiscardingSink<>());

        List<String> vertices = Arrays.stream(env.getStreamGraph().getJobGraph().getVerticesAsArray())
                .map(JobVertex::getName)
                .toList();

        String sortAndDetection = vertices.stream()
                .filter(name -> name.contains("sort-sensor-time-uid")
                        && name.contains("fused-detection"))
                .findFirst()
                .orElseThrow(() -> new AssertionError(
                        "sort and detection were materialised as separate vertices: " + vertices));

        assertFalse(sortAndDetection.contains("anti-join-already-reported"),
                "the map-partition UDF thread must end at the anti-join network boundary");
        assertTrue(vertices.stream().anyMatch(name ->
                        name.contains("anti-join-already-reported")
                                && !name.contains("fused-detection")),
                () -> "anti-join was not a separate downstream vertex: " + vertices);
    }

    @Test
    void detectsAcrossEverySensorInTheCorpus() throws Exception {
        List<RowData> corpus = List.of(
                zoneIdentifierDeletion("sensor-a", 0, "evt-1"),
                svchost("sensor-b", 0, "evt-2", 900L),
                office("sensor-b", 5, "evt-3", 4400L, 900L));

        assertEquals(List.of("R-0001|sensor-a|evt-1", "R-0002|sensor-b|evt-2"),
                identities(run(corpus)));
    }

    /**
     * The corpus is fed in an order no sort would produce, on purpose. R-0002's second step
     * must arrive after its first for the sequence to match, so a broken sort key or a lost
     * shuffle shows up here as a missing detection rather than as a passing test.
     */
    @Test
    void reordersAShuffledCorpusBackIntoPerSensorTimeOrder() throws Exception {
        List<RowData> corpus = new ArrayList<>();
        for (int sensor = 0; sensor < 12; sensor++) {
            String id = "sensor-%03d".formatted(sensor);
            corpus.add(office(id, 60, id + "-office", 4400L, 900L));
            corpus.add(svchost(id, 10, id + "-svchost", 900L));
            for (int n = 0; n < 20; n++) {
                corpus.add(noise(id, 20 + n, id + "-noise-" + n));
            }
        }
        Collections.shuffle(corpus, new Random(20260807L));

        List<String> expected = new ArrayList<>();
        for (int sensor = 0; sensor < 12; sensor++) {
            expected.add("R-0002|sensor-%03d|sensor-%03d-svchost".formatted(sensor, sensor));
        }
        Collections.sort(expected);

        assertEquals(expected, identities(run(corpus)));
    }

    /** Exact duplicates from the at-least-once ingest path must not become duplicate detections. */
    @Test
    void collapsesDuplicatedEventsInsteadOfDetectingTwice() throws Exception {
        List<RowData> corpus = List.of(
                zoneIdentifierDeletion("sensor-a", 0, "evt-1"),
                zoneIdentifierDeletion("sensor-a", 0, "evt-1"),
                zoneIdentifierDeletion("sensor-a", 0, "evt-1"));

        assertEquals(List.of("R-0001|sensor-a|evt-1"), identities(run(corpus)));
    }

    /**
     * A near miss that differs from a true positive in exactly one dimension: the Office
     * process names a parent pid that is not the svchost's. These matter more than the hits —
     * they are what stops a regression passing by accident.
     */
    @Test
    void doesNotDetectWhenTheParentPidDoesNotMatch() throws Exception {
        List<RowData> corpus = List.of(
                svchost("sensor-b", 0, "evt-1", 900L),
                office("sensor-b", 5, "evt-2", 4400L, 901L));

        assertEquals(List.of(), identities(run(corpus)));
    }

    @Test
    void doesNotDetectWhenTheSecondStepIsOnADifferentSensor() throws Exception {
        List<RowData> corpus = List.of(
                svchost("sensor-b", 0, "evt-1", 900L),
                office("sensor-c", 5, "evt-2", 4400L, 900L));

        assertEquals(List.of(), identities(run(corpus)));
    }

    /** The anti-join: a detection a previous run already wrote must not be written again. */
    @Test
    void dropsCandidatesAPreviousRunAlreadyReported() throws Exception {
        List<RowData> corpus = List.of(
                zoneIdentifierDeletion("sensor-a", 0, "evt-1"),
                svchost("sensor-b", 0, "evt-2", 900L),
                office("sensor-b", 5, "evt-3", 4400L, 900L));

        String reported = run(corpus).stream()
                .filter(row -> "R-0001".equals(row.getString(RULE_ID).toString()))
                .map(row -> row.getString(DETECTION_ID).toString())
                .findFirst()
                .orElseThrow();

        assertEquals(List.of("R-0002|sensor-b|evt-2"),
                identities(run(corpus, List.of(reported), false)));
    }

    /**
     * Re-running the same corpus against everything it produced writes nothing. This is the
     * property the daily schedule depends on — consecutive runs overlap by 48h and legitimately
     * re-derive each other's chains — and it is the same check that will prove the Flink and
     * Spark jobs equivalent against a live table.
     */
    @Test
    void rerunningAgainstItsOwnOutputWritesNothing() throws Exception {
        List<RowData> corpus = List.of(
                zoneIdentifierDeletion("sensor-a", 0, "evt-1"),
                svchost("sensor-b", 0, "evt-2", 900L),
                office("sensor-b", 5, "evt-3", 4400L, 900L));

        List<String> reported = run(corpus).stream()
                .map(row -> row.getString(DETECTION_ID).toString())
                .toList();

        assertEquals(List.of(), identities(run(corpus, reported, false)));
    }

    /**
     * The detection identity must be derived from the finding, never generated, or the
     * anti-join above would be comparing fresh random ids and could never match.
     */
    @Test
    void producesTheSameDetectionIdsOnEveryRun() throws Exception {
        List<RowData> corpus = List.of(zoneIdentifierDeletion("sensor-a", 0, "evt-1"));

        assertEquals(run(corpus).get(0).getString(DETECTION_ID).toString(),
                run(corpus).get(0).getString(DETECTION_ID).toString());
    }

    /** See {@link Recycle}: the correctness property that would fail silently, not loudly. */
    @Test
    void boundEventsSurviveAReusingReader() throws Exception {
        List<RowData> corpus = new ArrayList<>();
        corpus.add(svchost("sensor-b", 0, "evt-svchost", 900L));
        // enough intervening events that a recycled row would certainly have been overwritten
        // by the time the second step arrives and the detection is emitted
        for (int n = 0; n < 200; n++) {
            corpus.add(noise("sensor-b", 1 + n, "evt-noise-" + n));
        }
        corpus.add(office("sensor-b", 500, "evt-office", 4400L, 900L));

        List<RowData> detections = run(corpus, List.of(), true);

        assertEquals(List.of("R-0002|sensor-b|evt-svchost"), identities(detections));
        List<String> matched = new ArrayList<>();
        RowData detection = detections.get(0);
        for (int i = 0; i < detection.getArray(MATCHED_EVENTS).size(); i++) {
            matched.add(detection.getArray(MATCHED_EVENTS).getRow(i, 3).getString(1).toString());
        }
        assertEquals(List.of("evt-svchost", "evt-office"), matched,
                "a recycled RowData would have made the step-1 binding read a later event");
    }

    @Test
    void anEmptyCorpusProducesNothing() throws Exception {
        assertTrue(run(List.of()).isEmpty());
    }
}
