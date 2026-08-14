package com.rmtronics.edr.spark;

import com.rmtronics.edr.common.Tables;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Installs {@link RunMetricsListener} and writes its one row to {@code edr.spark_runs}.
 *
 * <p>Registration and writing are split, and each half is the way it is for its own reason.
 *
 * <p><b>Registration is {@code spark.extraListeners}</b>, set in every job's
 * {@code sparkConf}, because that is the only hook that exists before the executors
 * register. {@link #install} then merely confirms it and warns loudly if the conf is
 * missing — see its javadoc for what a late registration silently costs.
 *
 * <p><b>Writing is an explicit call</b> on the way out, immediately before
 * {@code spark.stop()}, because a listener cannot write this row from
 * {@code onApplicationEnd}: that callback fires during {@code SparkContext.stop()}, when
 * no further job can be scheduled and {@code writeTo(...).append()} would fail.
 *
 * <p>Both methods are static and take a {@link SparkSession} so the PySpark maintenance
 * jobs can call the same implementation through {@code spark._jvm} rather than growing a
 * second, drifting copy of the aggregation in Python:
 *
 * <pre>
 * spark._jvm.com.rmtronics.edr.spark.SparkRuns.install(spark._jsparkSession)
 * ...
 * spark._jvm.com.rmtronics.edr.spark.SparkRuns.write(
 *         spark._jsparkSession, "lakehouse", "maintenance-nightly", run_id, "success")
 * </pre>
 */
public final class SparkRuns {

    private static final Logger LOG = LoggerFactory.getLogger(SparkRuns.class);

    /** One JVM is one Spark application, so a single reference is the whole registry. */
    private static final AtomicReference<RunMetricsListener> INSTALLED = new AtomicReference<>();

    public static final StructType SCHEMA = DataTypes.createStructType(new StructField[]{
            DataTypes.createStructField("run_id", DataTypes.StringType, false),
            DataTypes.createStructField("app_name", DataTypes.StringType, false),
            DataTypes.createStructField("app_id", DataTypes.StringType, true),
            DataTypes.createStructField("engine", DataTypes.StringType, true),
            DataTypes.createStructField("started_at", DataTypes.TimestampType, true),
            DataTypes.createStructField("finished_at", DataTypes.TimestampType, true),
            DataTypes.createStructField("status", DataTypes.StringType, true),
            DataTypes.createStructField("total_cores", DataTypes.IntegerType, true),
            DataTypes.createStructField("peak_executors", DataTypes.IntegerType, true),
            DataTypes.createStructField("executors_added", DataTypes.LongType, true),
            DataTypes.createStructField("executors_removed", DataTypes.LongType, true),
            DataTypes.createStructField("tasks_total", DataTypes.LongType, true),
            DataTypes.createStructField("tasks_failed", DataTypes.LongType, true),
            DataTypes.createStructField("stages_total", DataTypes.IntegerType, true),
            DataTypes.createStructField("stages_failed", DataTypes.LongType, true),
            DataTypes.createStructField("task_duration_p50_ms", DataTypes.LongType, true),
            DataTypes.createStructField("task_duration_p95_ms", DataTypes.LongType, true),
            DataTypes.createStructField("task_duration_max_ms", DataTypes.LongType, true),
            DataTypes.createStructField("executor_run_time_ms", DataTypes.LongType, true),
            DataTypes.createStructField("executor_cpu_time_ms", DataTypes.LongType, true),
            DataTypes.createStructField("jvm_gc_time_ms", DataTypes.LongType, true),
            DataTypes.createStructField("shuffle_write_bytes", DataTypes.LongType, true),
            DataTypes.createStructField("shuffle_write_records", DataTypes.LongType, true),
            DataTypes.createStructField("shuffle_write_time_ms", DataTypes.LongType, true),
            DataTypes.createStructField("shuffle_local_bytes", DataTypes.LongType, true),
            DataTypes.createStructField("shuffle_remote_bytes", DataTypes.LongType, true),
            DataTypes.createStructField("shuffle_fetch_wait_ms", DataTypes.LongType, true),
            DataTypes.createStructField("memory_spilled_bytes", DataTypes.LongType, true),
            DataTypes.createStructField("disk_spilled_bytes", DataTypes.LongType, true),
            DataTypes.createStructField("input_bytes_read", DataTypes.LongType, true),
            DataTypes.createStructField("input_records_read", DataTypes.LongType, true),
            DataTypes.createStructField("output_bytes_written", DataTypes.LongType, true),
            DataTypes.createStructField("output_records_written", DataTypes.LongType, true),
            // Pruning, from the .files metadata table — see ScanFootprint for why neither
            // Spark's task metrics nor Iceberg's MetricsReporter can supply it here.
            // Null, never zero, when the job did not measure it.
            DataTypes.createStructField("scan_files_read", DataTypes.LongType, true),
            DataTypes.createStructField("scan_bytes_read", DataTypes.LongType, true),
            DataTypes.createStructField("scan_files_total", DataTypes.LongType, true),
            DataTypes.createStructField("scan_bytes_total", DataTypes.LongType, true),
    });

    private SparkRuns() {
    }

    /** Called by {@link RunMetricsListener}'s constructor, including Spark's own. */
    static void adopt(RunMetricsListener listener) {
        INSTALLED.set(listener);
    }

    /** The registered listener, or null. Visible for testing the registration path. */
    static RunMetricsListener registered() {
        return INSTALLED.get();
    }

    /**
     * Confirms a listener is registered, and registers one as a fallback if the job's
     * {@code sparkConf} is missing {@code spark.extraListeners}.
     *
     * <p>The fallback is genuinely degraded, not merely untidy: a listener added after
     * {@code getOrCreate()} has already missed every {@code SparkListenerExecutorAdded},
     * because Spark does not replay events to late subscribers. Task and stage metrics
     * still arrive — those events come later — so the row is written either way, but the
     * executor columns read 0. Hence a warning that says exactly which knob fixes it
     * rather than a silent zero.
     */
    public static RunMetricsListener install(SparkSession spark) {
        RunMetricsListener registered = INSTALLED.get();
        if (registered != null) {
            LOG.info("run metrics listener registered via spark.extraListeners for application {}",
                    spark.sparkContext().applicationId());
            return registered;
        }
        RunMetricsListener listener = new RunMetricsListener(); // adopts itself
        spark.sparkContext().addSparkListener(listener);
        LOG.warn("run metrics listener was NOT registered via spark.extraListeners, so it joined"
                        + " the bus after the executors registered and cannot see them:"
                        + " peak_executors and total_cores will be 0 for application {}."
                        + " Add spark.extraListeners={} to this job's sparkConf.",
                spark.sparkContext().applicationId(), RunMetricsListener.class.getName());
        return listener;
    }

    /**
     * Appends one row describing this application. Called on the failure path too — a run
     * that died is exactly the run whose cost someone will want to read — and, like
     * {@code writeRuleRun}, it never lets its own failure mask the failure it is describing.
     *
     * @param catalog the Spark catalog holding the {@code edr} namespace ({@code lakehouse}),
     *                spelled out rather than assumed so the same job can be pointed at the
     *                DR catalog without editing code
     * @param runId   the same audit id the job writes into {@code edr.rule_runs}, which is
     *                what joins the two tables in Grafana
     */
    /** For jobs with no scan worth measuring — the PySpark maintenance set and the report. */
    public static void write(SparkSession spark, String catalog, String appName,
                             String runId, String status) {
        write(spark, catalog, appName, runId, status, ScanFootprint.UNMEASURED);
    }

    public static void write(SparkSession spark, String catalog, String appName,
                             String runId, String status, ScanFootprint scan) {
        RunMetricsListener listener = INSTALLED.get();
        if (listener == null) {
            // a row of zeros would read as "this run did no work", which is a lie rather
            // than a gap — say nothing instead, loudly
            LOG.error("no run metrics listener installed; not writing a {} row for {}",
                    Tables.SPARK_RUNS, runId);
            return;
        }
        try {
            RunMetrics m = listener.snapshot();
            Row row = RowFactory.create(
                    runId,
                    appName,
                    spark.sparkContext().applicationId(),
                    "spark",
                    // the engine's own clock, not the job's: this row describes the
                    // application, and using it uniformly keeps all five jobs comparable
                    new Timestamp(spark.sparkContext().startTime()),
                    Timestamp.from(Instant.now()),
                    status,
                    m.totalCores(),
                    m.peakExecutors(),
                    m.executorsAdded(),
                    m.executorsRemoved(),
                    m.tasksTotal(),
                    m.tasksFailed(),
                    m.stagesTotal(),
                    m.stagesFailed(),
                    m.taskDurationP50Ms(),
                    m.taskDurationP95Ms(),
                    m.taskDurationMaxMs(),
                    m.executorRunTimeMs(),
                    m.executorCpuTimeMs(),
                    m.jvmGcTimeMs(),
                    m.shuffleWriteBytes(),
                    m.shuffleWriteRecords(),
                    m.shuffleWriteTimeMs(),
                    m.shuffleLocalBytes(),
                    m.shuffleRemoteBytes(),
                    m.shuffleFetchWaitMs(),
                    m.memorySpilledBytes(),
                    m.diskSpilledBytes(),
                    m.inputBytesRead(),
                    m.inputRecordsRead(),
                    m.outputBytesWritten(),
                    m.outputRecordsWritten(),
                    scan.filesRead(),
                    scan.bytesRead(),
                    scan.filesTotal(),
                    scan.bytesTotal());
            spark.createDataFrame(List.of(row), SCHEMA)
                    .writeTo(catalog + "." + Tables.SPARK_RUNS)
                    .append();
            LOG.info("run {} {}: {} tasks ({} failed) over {} cores, {} ms executor time,"
                            + " {} ms GC, {} bytes shuffled, {} bytes spilled to disk;"
                    + " scan opened {} of {} files ({} of {} bytes)",
                    runId, appName, m.tasksTotal(), m.tasksFailed(), m.totalCores(),
                    m.executorRunTimeMs(), m.jvmGcTimeMs(), m.shuffleWriteBytes(),
                    m.diskSpilledBytes(), scan.filesRead(), scan.filesTotal(),
                    scan.bytesRead(), scan.bytesTotal());
        } catch (Exception e) {
            LOG.error("could not write the {} row for {}", Tables.SPARK_RUNS, runId, e);
        }
    }
}
