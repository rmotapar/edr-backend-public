package com.rmtronics.edr.detect;

import com.rmtronics.edr.common.Fields;
import com.rmtronics.edr.common.Tables;
import com.rmtronics.edr.detect.core.Ruleset;
import com.rmtronics.edr.detect.core.ScanProjection;
import com.rmtronics.edr.detect.core.ScanWindow;
import com.rmtronics.edr.spark.ScanFootprint;
import com.rmtronics.edr.spark.SparkRuns;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.DataFrameReader;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.util.LongAccumulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Date;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;

/**
 * The daily detection run: read one 72h window of {@code edr.events}, evaluate every rule
 * in a single pass, and append whatever is new to {@code edr.detections}.
 *
 * <p>The shape of the job is the design's central claim made executable — <b>one shuffle,
 * one pass</b>. The corpus is read with the partitions and columns the ruleset actually
 * needs, hash-partitioned by {@code sensor_id} exactly once, sorted locally, and streamed
 * through every rule's state machine together. Adding rules costs CPU inside that pass; it
 * never costs another scan of the lake, which is why a hundred rules and three rules have
 * the same I/O profile.
 *
 * <p><b>Idempotency</b> is not a mode, it is a property of three facts that hold together:
 * {@code detection_id} is a hash of (rule, sensor, anchor event) rather than a random UUID;
 * the events are read at a pinned snapshot, so a re-run sees exactly the corpus the first
 * run saw even if ingest never paused; and every candidate is anti-joined against what has
 * already been reported before it is written. Run it twice for the same date, or let two
 * consecutive days overlap by 48h, and the table is identical either way.
 *
 * <p>Every run also appends one row to {@code edr.rule_runs} — including runs that fail.
 * A detection whose provenance cannot be reconstructed is not evidence, so the ruleset
 * version, the snapshot read and the counts are written even when the answer is "this run
 * ran with one rule quarantined".
 */
public final class DetectionJob {

    private static final Logger LOG = LoggerFactory.getLogger(DetectionJob.class);

    /** Total columns in {@code edr.events}; used only to report how much the projection saved. */
    private static final int EVENT_COLUMNS = 19;

    private static final String STATUS_SUCCESS = "success";
    private static final String STATUS_DEGRADED = "degraded";
    private static final String STATUS_FAILED = "failed";

    private final SparkSession spark;
    private final JobOptions options;

    public DetectionJob(SparkSession spark, JobOptions options) {
        this.spark = spark;
        this.options = options;
    }

    public static void main(String[] args) {
        JobOptions options = JobOptions.parse(args);
        // no master, no catalog config: spark-submit owns the environment. The job would
        // otherwise carry defaults that disagree with the cluster it is running on. The
        // one exception is the catalog bearer token, which Spark cannot substitute from
        // the environment itself — see CatalogToken.
        SparkSession.Builder builder = SparkSession.builder()
                .appName("edr-detect-" + options.reportDate());
        com.rmtronics.edr.common.CatalogToken.sparkConfig(options.catalog()).forEach(builder::config);
        SparkSession spark = builder.getOrCreate();
        // before the first query, or the listener misses the stages it is meant to measure
        SparkRuns.install(spark);
        try {
            new DetectionJob(spark, options).run();
        } finally {
            spark.stop();
        }
    }

    public void run() {
        Instant startedAt = Instant.now();
        ScanWindow window = options.window();

        if (options.bootstrapDdl()) {
            bootstrap();
        }

        // rows read from the table, immune to task retries — see ScanCounter
        ScanCounter scanCounter = new ScanCounter();
        spark.sparkContext().addSparkListener(scanCounter);
        long eventsScanned = 0;
        LongAccumulator eventsExamined = spark.sparkContext().longAccumulator("events_examined");
        LongAccumulator partialsDropped = spark.sparkContext().longAccumulator("partials_dropped");
        LongAccumulator duplicatesDropped = spark.sparkContext().longAccumulator("duplicates_dropped");
        Long snapshotId = null;
        Ruleset ruleset = null;

        try {
            // inside the try, so that an unreadable rules mount also lands in rule_runs
            ruleset = Ruleset.compile(options.rulesDir(), options.maxPartials());
            if (ruleset.activeRules().isEmpty()) {
                throw new IllegalStateException("no executable rules compiled from " + options.rulesDir()
                        + " — refusing to report a day as clean on an empty ruleset");
            }

            ScanProjection projection = ScanProjection.forRules(ruleset.activeRules());
            snapshotId = currentSnapshotId(qualified(Tables.EVENTS));
            LOG.info("run {} report_date={} window {} .. {} ({}h) ruleset={} snapshot={}",
                    options.runId(), options.reportDate(), window.startInclusive(), window.endExclusive(),
                    window.duration().toHours(), ruleset.version(), snapshotId);
            if (options.sensorId() != null) {
                LOG.info("scoped to sensor {} — a diagnostic run; idempotency is unchanged,"
                        + " the nightly whole-fleet run still covers this sensor", options.sensorId());
            }
            if (window.duration().compareTo(ScanWindow.LOOKBACK) < 0) {
                // said out loud because it is the one thing a short window silently changes:
                // recall is complete only for chains that lie wholly inside it
                LOG.info("window is {}h, shorter than the {}h lookback — this run sees chains"
                                + " wholly inside it and may cut one that began earlier;"
                                + " the nightly run for {} still covers the whole day",
                        window.duration().toHours(), ScanWindow.LOOKBACK.toHours(), options.reportDate());
            }
            LOG.info("pruning: {}", projection.describe(EVENT_COLUMNS));

            DetectionPass pass = new DetectionPass(
                    ruleset,
                    projection.columns(),
                    options.runId(),
                    snapshotId,
                    Date.valueOf(options.reportDate()),
                    // detected_at is the run's start, not each row's wall clock: one run, one
                    // answer, and a re-run cannot produce cosmetically different rows
                    Timestamp.from(startedAt),
                    eventsExamined,
                    partialsDropped,
                    duplicatesDropped);

            // Spark labels a job by its CALL SITE — the first stack frame outside Spark's
            // own packages — which for this job means unreadable entries like
            // "append at SparkRuns.java:189". Stages themselves are not ours to name: the
            // DAGScheduler derives them by cutting at shuffle boundaries, so the only way
            // to change the stage COUNT is to change the shuffles. The description is the
            // part we do control, and it is what makes the History Server legible.
            describe("scan + sort the " + window.duration().toHours() + "h window");
            JavaRDD<Row> rows = ordered(read(window, projection, snapshotId), projection).javaRDD()
                    .mapPartitions(pass);
            Dataset<Row> produced = spark.createDataFrame(rows, Schemas.DETECTIONS);

            // materialise once: the anti-join and the write would otherwise re-run the whole
            // 72h pass, and the accumulators would count it twice
            produced.cache();
            long candidates = produced.count();
            // read immediately after the action that materialises the scan: the anti-join
            // below reads the detections table and would otherwise be counted as scanned
            eventsScanned = scanCounter.rowsRead();

            // cached for the same reason: counting and then writing must be the same answer,
            // not two evaluations of a join whose right side is a table under active append
            describe("anti-join against previously reported detections");
            Dataset<Row> fresh = antiJoinAlreadyReported(produced, window).cache();
            long written = fresh.count();
            describe("append new detections");
            append(fresh, qualified(Tables.DETECTIONS));
            fresh.unpersist();
            produced.unpersist();

            // What the anti-join removed. Recorded rather than merely logged because a run
            // that writes nothing and a run that found nothing look identical in the
            // detections table, and only one of those is the pipeline working: the steady
            // rerun that contributes zero new rows is idempotency doing its job, not a
            // broken scan. Derived from the two counts above rather than from an
            // accumulator, so unlike partials_dropped it survives a task retry intact —
            // both operands are actions over cached DataFrames, which Spark does not replay.
            long deduped = candidates - written;

            String status = ruleset.quarantined().isEmpty() ? STATUS_SUCCESS : STATUS_DEGRADED;
            LOG.info("run {} {}: {} rows scanned, {} duplicates dropped, {} candidates,"
                            + " {} new detections written, {} already reported,"
                            + " {} partial matches dropped by the cap",
                    options.runId(), status, eventsScanned, duplicatesDropped.value(),
                    candidates, written, deduped, partialsDropped.value());

            describe("audit: rule_runs");
            writeRuleRun(ruleset, startedAt, status, snapshotId,
                    eventsScanned, written, partialsDropped.value(),
                    duplicatesDropped.value(), deduped);
            // what the run concluded, then what it cost — same run_id joins the two
            describe("audit: spark_runs");
            SparkRuns.write(spark, options.catalog(), "edr-detection", options.runId(), status,
                    scanFootprint(window, projection));
        } catch (RuntimeException e) {
            LOG.error("run {} failed for report_date {}", options.runId(), options.reportDate(), e);
            // the audit row is written before rethrowing: a failed run that leaves no trace
            // is indistinguishable from a run that never happened
            // detections_deduped is null, not 0: the run died before the anti-join could say
            // how many candidates were already reported, and 0 would read as "it checked and
            // found none". The counts that ARE known are still filed.
            writeRuleRun(ruleset, startedAt, STATUS_FAILED, snapshotId,
                    eventsScanned, 0L, partialsDropped.value(),
                    duplicatesDropped.value(), null);
            SparkRuns.write(spark, options.catalog(), "edr-detection", options.runId(), STATUS_FAILED);
            throw e;
        }
    }

    /**
     * How much of the table the scan's partition predicate actually opened.
     *
     * <p>Read from the {@code .files} metadata table rather than from any in-process
     * metric, for the reasons catalogued on {@link ScanFootprint}. It is the same SQL-only
     * approach {@link #currentSnapshotId} takes, and it costs one metadata query against
     * manifests the planner has already read.
     *
     * <p>The predicate mirrors {@link #read} exactly — day partitions in the window, and
     * only the event classes some rule references. If the two ever drift, this number
     * silently stops describing the scan it claims to, so they are deliberately adjacent.
     */
    private ScanFootprint scanFootprint(ScanWindow window, ScanProjection projection) {
        try {
            Dataset<Row> files = spark.read().format("iceberg")
                    .load(qualified(Tables.EVENTS) + ".files");
            Row total = files.agg(
                    functions.count(lit(1)).as("files"),
                    functions.sum(col("file_size_in_bytes")).as("bytes")).first();
            Row read = files
                    .where(col("partition.event_timestamp_day")
                            .geq(lit(Date.valueOf(window.startInclusive()
                                    .atZone(java.time.ZoneOffset.UTC).toLocalDate())))
                            .and(col("partition.event_timestamp_day")
                                    .lt(lit(Date.valueOf(window.endExclusive()
                                            .atZone(java.time.ZoneOffset.UTC).toLocalDate())))))
                    .where(col("partition.event_class").isin(projection.eventClasses().toArray()))
                    .agg(functions.count(lit(1)).as("files"),
                            functions.sum(col("file_size_in_bytes")).as("bytes")).first();
            ScanFootprint footprint = new ScanFootprint(
                    read.isNullAt(0) ? null : read.getLong(0),
                    read.isNullAt(1) ? null : read.getLong(1),
                    total.isNullAt(0) ? null : total.getLong(0),
                    total.isNullAt(1) ? null : total.getLong(1));
            LOG.info("pruning measured: opened {} of {} data files, {} of {} bytes",
                    footprint.filesRead(), footprint.filesTotal(),
                    footprint.bytesRead(), footprint.bytesTotal());
            return footprint;
        } catch (RuntimeException e) {
            // an unmeasured footprint is a gap; a zeroed one would be a lie
            LOG.warn("could not measure the scan footprint", e);
            return ScanFootprint.UNMEASURED;
        }
    }

    /**
     * Names the next Spark job in the UI and the History Server. Without it every entry is
     * labelled by whichever line happened to trigger the action, which is accurate and
     * unreadable.
     */
    private void describe(String what) {
        spark.sparkContext().setJobDescription(options.runId() + " — " + what);
    }

    // ---- reading ----

    /**
     * Pins the snapshot the run reads. Ingest never stops, so without this a retry — or
     * simply the anti-join reading the table a second time — would see rows the first pass
     * did not, and "run it again and get the same answer" would quietly stop being true.
     * Read from the {@code refs} metadata table rather than the Iceberg Java API so the job
     * depends only on the SQL surface the catalog already exposes.
     */
    private Long currentSnapshotId(String table) {
        try {
            List<Row> refs = spark
                    .sql("SELECT snapshot_id FROM " + table + ".refs WHERE name = 'main'")
                    .collectAsList();
            return refs.isEmpty() ? null : refs.get(0).getLong(0);
        } catch (RuntimeException e) {
            // an empty or freshly created table has no main ref; read unpinned rather than
            // fail, but say so, because an unpinned run is not reproducible
            LOG.warn("no current snapshot for {} ({}), reading unpinned", table, e.getMessage());
            return null;
        }
    }

    private Dataset<Row> read(ScanWindow window, ScanProjection projection, Long snapshotId) {
        DataFrameReader reader = spark.read();
        if (snapshotId != null) {
            // `versionAsOf`, not `snapshot-id`: Iceberg 1.11 removed the latter and fails
            // the read outright rather than silently scanning the live table, which is the
            // right trade — an unpinned read would make the run non-reproducible.
            reader = reader.option("versionAsOf", snapshotId);
        }
        Column[] columns = projection.columns().stream().map(functions::col).toArray(Column[]::new);
        Dataset<Row> events = reader.table(qualified(Tables.EVENTS))
                // a half-open range on the partition column: Iceberg turns this into a
                // days(event_timestamp) partition predicate, so the run opens 3 day-partitions
                // out of the 90 the table retains
                .where(col(Fields.EVENT_TIMESTAMP).geq(lit(Timestamp.from(window.startInclusive())))
                        .and(col(Fields.EVENT_TIMESTAMP).lt(lit(Timestamp.from(window.endExclusive())))))
                // and only the classes some rule can match; event_class is the second
                // partition field, so this is metadata-level, not a row filter
                .where(col("event_class").isin(projection.eventClasses().toArray()));
        if (options.sensorId() != null) {
            // pushed down to Iceberg like the predicates above; the ingest files are
            // locally sorted by (customer, sensor, ts), so sensor min/max statistics skip
            // most row groups. Day/class partition pruning is unchanged.
            events = events.where(col(Fields.SENSOR_ID).equalTo(lit(options.sensorId())));
        }
        return events.select(columns);
    }

    /**
     * The run's only shuffle. {@code repartition} by sensor puts every event of a sensor in
     * one partition; {@code sortWithinPartitions} then orders them locally — an
     * {@code orderBy} would have added a second, range-partitioning shuffle for an ordering
     * no consumer needs. {@code event_unique_id} is the third key so exact duplicates land
     * adjacent and dedup rides this sort for free.
     */
    private Dataset<Row> ordered(Dataset<Row> events, ScanProjection projection) {
        if (!projection.columns().contains(Fields.SENSOR_ID)) {
            throw new IllegalStateException("sensor_id must be projected — it is the shuffle key");
        }
        return events
                .repartition(col(Fields.SENSOR_ID))
                .sortWithinPartitions(
                        col(Fields.SENSOR_ID), col(Fields.EVENT_TIMESTAMP), col(Fields.EVENT_UNIQUE_ID));
    }

    // ---- writing ----

    /**
     * Removes detections a previous run already reported. Overlapping windows mean two
     * consecutive daily runs legitimately derive the same chain; the deterministic
     * {@code detection_id} makes "already reported" an equality test rather than a
     * heuristic. The lookback matches the window overlap and is deliberately unbounded
     * forwards, because backfilling an old date after newer ones have run is a normal
     * operation and must not duplicate what those runs already wrote.
     */
    private Dataset<Row> antiJoinAlreadyReported(Dataset<Row> produced, ScanWindow window) {
        Dataset<Row> reported = spark.read().table(qualified(Tables.DETECTIONS))
                .where(col("report_date").geq(lit(Date.valueOf(window.earliestOverlappingReportDate()))))
                .select(col("detection_id"));
        return produced.join(
                reported,
                produced.col("detection_id").equalTo(reported.col("detection_id")),
                "left_anti");
    }

    /**
     * @param ruleset           null when the run failed before the rules could be compiled
     * @param detectionsDeduped null when the run never reached the anti-join
     */
    private void writeRuleRun(Ruleset ruleset, Instant startedAt, String status, Long snapshotId,
                              long eventsScanned, long detectionsWritten, long partialsDropped,
                              long duplicatesDropped, Long detectionsDeduped) {
        try {
            List<Row> rules = new ArrayList<>();
            if (ruleset != null) {
                for (Ruleset.RuleAudit audit : ruleset.audit()) {
                    rules.add(RowFactory.create(audit.ruleId(), audit.ruleVersion(), audit.status()));
                }
            }
            Row row = RowFactory.create(
                    options.runId(),
                    Date.valueOf(options.reportDate()),
                    Timestamp.from(startedAt),
                    Timestamp.from(Instant.now()),
                    status,
                    snapshotId,
                    ruleset == null ? "uncompiled" : ruleset.version(),
                    rules,
                    eventsScanned,
                    detectionsWritten,
                    partialsDropped,
                    duplicatesDropped,
                    detectionsDeduped);
            append(spark.createDataFrame(List.of(row), Schemas.RULE_RUNS), qualified(Tables.RULE_RUNS));
        } catch (RuntimeException e) {
            // never let the audit write mask the real failure it is describing
            LOG.error("could not write the rule_runs row for {}", options.runId(), e);
        }
    }

    /**
     * The v2 append path: it resolves columns by name against the existing table and
     * refuses to create one implicitly, so a mistyped catalog fails loudly instead of
     * quietly materialising a second, empty {@code detections} table somewhere.
     */
    private void append(Dataset<Row> data, String table) {
        try {
            data.writeTo(table).append();
        } catch (NoSuchTableException e) {
            throw new IllegalStateException(
                    table + " does not exist — run once with --bootstrap-ddl, or create the"
                            + " edr tables from Tables.ALL_DDL", e);
        }
    }

    // ---- naming ----

    private void bootstrap() {
        LOG.info("bootstrap-ddl: creating the edr tables in catalog {}", options.catalog());
        spark.sql("CREATE NAMESPACE IF NOT EXISTS " + options.catalog() + "." + Tables.NAMESPACE);
        for (String ddl : Tables.ALL_DDL) {
            spark.sql(qualify(ddl));
        }
        evolve();
    }

    /**
     * Brings a table that already existed up to the columns {@link Tables#ALL_DDL} now
     * creates. Guarded by reading the live schema rather than by catching the error, because
     * {@code ADD COLUMN} throws the same class of exception for "already there" as for a
     * typo in the type — and this runs on the DR-restore path, where a swallowed DDL error
     * is how a region ends up quietly missing a column.
     */
    private void evolve() {
        for (Tables.Addition addition : Tables.ADDITIONS) {
            String table = qualified(addition.table());
            if (List.of(spark.table(table).columns()).contains(addition.column())) {
                continue;
            }
            LOG.info("bootstrap-ddl: adding {}.{}", table, addition.column());
            spark.sql(qualify(addition.ddl()));
        }
    }

    private String qualified(String table) {
        return options.catalog() + "." + table;
    }

    /**
     * {@link Tables} names its tables {@code edr.<name>} with no catalog, so the same DDL
     * can be pointed at the primary or the DR catalog. Rewriting here — rather than
     * {@code SET CATALOG} — keeps every statement this job issues fully qualified, so a
     * stray session default can never send a write to the wrong region.
     */
    String qualify(String sql) {
        String out = sql;
        // Tables.ALL, never a literal list: spark_runs was added to ALL_DDL and missed
        // here, so its CREATE went out unqualified and only worked because the primary
        // catalog is the session default. On the DR catalog it would have created the
        // table in the wrong region — silently, which is the failure this method exists
        // to prevent.
        for (String table : Tables.ALL) {
            out = out.replace(table, qualified(table));
        }
        return out;
    }
}
