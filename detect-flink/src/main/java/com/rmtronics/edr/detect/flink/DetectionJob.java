package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.detect.core.Ruleset;
import com.rmtronics.edr.detect.core.ScanProjection;
import com.rmtronics.edr.detect.core.ScanWindow;
import com.rmtronics.edr.flink.RestCatalogLoader;
import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.IcebergSink;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;

/**
 * The daily detection run on Flink batch: read one 72h window of {@code edr.events}, evaluate
 * every rule in a single pass, and append whatever is new to {@code edr.detections}.
 *
 * <p>This is the same job as {@code detect-spark}'s {@code DetectionJob}, on the other engine,
 * writing the same rows to the same tables. It exists to answer "why Spark for detection when
 * the streaming half already runs on Flink?" with a measurement rather than an opinion, and
 * the two are comparable by construction: {@code detection_id} is derived from
 * {@code (rule_id, sensor_id, anchor_event_id)} rather than generated, so the same corpus and
 * the same ruleset must produce the same set of detections whichever engine derives them —
 * and running this job against a table the Spark job already wrote must append exactly zero
 * rows. {@code run_id} defaults to {@code detect-flink-<date>} so {@code edr.rule_runs} can
 * still tell the two apart.
 *
 * <p>The shape is the design's central claim made executable — <b>one shuffle, one pass</b>.
 * The corpus is read with only the partitions and columns the ruleset needs,
 * hash-partitioned by {@code sensor_id} exactly once, sorted locally, and streamed through
 * every rule's state machine together. Adding rules costs CPU inside that pass; it never
 * costs another scan of the lake. Where Flink forced a different shape than Spark, the
 * reasoning is on {@link ScanOrder} (why {@code partitionCustom} and not {@code keyBy}) and
 * {@link AntiJoin} (why the anti-join is written out by hand).
 *
 * <p>There is deliberately no {@code --bootstrap-ddl} here. The tables are created by
 * {@code detect-spark}, which has a SQL surface to create them with; a second implementation
 * of the same DDL is exactly the drift {@link com.rmtronics.edr.common.Tables} exists to
 * prevent.
 */
public final class DetectionJob {

    private static final Logger LOG = LoggerFactory.getLogger(DetectionJob.class);

    /** Total columns in {@code edr.events}; used only to report how much the projection saved. */
    private static final int EVENT_COLUMNS = 19;

    private static final String STATUS_SUCCESS = "success";
    private static final String STATUS_DEGRADED = "degraded";
    private static final String STATUS_FAILED = "failed";

    private final DetectConfig config;

    public DetectionJob(DetectConfig config) {
        this.config = config;
    }

    public static void main(String[] args) throws Exception {
        new DetectionJob(DetectConfig.from(args)).run();
    }

    public void run() throws Exception {
        Instant startedAt = Instant.now();
        ScanWindow window = ScanWindow.forReportDate(config.reportDate());

        CatalogLoader catalog = new RestCatalogLoader(config.catalogName(), config.catalog().properties());
        TableLoader events = TableLoader.fromCatalog(catalog, TableIdentifier.parse(config.eventsTable()));
        TableLoader detections =
                TableLoader.fromCatalog(catalog, TableIdentifier.parse(config.detectionsTable()));
        TableLoader ruleRuns = TableLoader.fromCatalog(catalog, TableIdentifier.parse(config.ruleRunsTable()));

        Ruleset ruleset = null;
        Long snapshotId = null;
        // all three stay 0 on the failure path, and that is the honest value here rather than
        // an understatement: Flink hands accumulators over in the JobExecutionResult, which a
        // job that threw never produces, so a failed run genuinely knows none of these
        long eventsScanned = 0;
        long partialsDropped = 0;
        long duplicates = 0;

        try {
            // inside the try, so that an unreadable rules mount also lands in rule_runs
            ruleset = Ruleset.compile(config.rulesDir(), config.maxPartials());
            if (ruleset.activeRules().isEmpty()) {
                throw new IllegalStateException("no executable rules compiled from " + config.rulesDir()
                        + " — refusing to report a day as clean on an empty ruleset");
            }
            ScanProjection projection = ScanProjection.forRules(ruleset.activeRules());

            Schema eventsSchema;
            try (TableLoader probe = events.clone()) {
                probe.open();
                Table table = probe.loadTable();
                eventsSchema = table.schema();
                // Pins the snapshot the run reads. Ingest never stops, so without this a
                // retried split — or the anti-join reading a table a second time — would see
                // rows the first pass did not, and "run it again and get the same answer"
                // would quietly stop being true. Flink talks to Iceberg directly, so this is
                // the current snapshot rather than Spark's read of the `refs` metadata table.
                snapshotId = table.currentSnapshot() == null ? null : table.currentSnapshot().snapshotId();
            }
            if (snapshotId == null) {
                // an empty or freshly created table has no current snapshot; read unpinned
                // rather than fail, but say so, because an unpinned run is not reproducible
                LOG.warn("no current snapshot for {}, reading unpinned", config.eventsTable());
            }

            // ONE list decides what the scan reads. The source projects this schema and
            // RowDataFields indexes the RowType converted from it; they are positional against
            // each other, so deriving them separately would read every field out of the wrong
            // column without erroring.
            Schema scanSchema = EventsScan.scanSchema(eventsSchema, projection);
            RowType eventsRowType = FlinkSchemaUtil.convert(scanSchema);
            Schema detectionsSchema = schemaOf(detections);

            LOG.info("run {} report_date={} window {} .. {} ({}h) ruleset={} snapshot={}",
                    config.runId(), config.reportDate(), window.startInclusive(), window.endExclusive(),
                    window.duration().toHours(), ruleset.version(), snapshotId);
            LOG.info("pruning: {}", projection.describe(EVENT_COLUMNS));

            JobExecutionResult result = execute(
                    events, detections, scanSchema, eventsRowType, detectionsSchema,
                    window, projection, ruleset, snapshotId, startedAt);

            eventsScanned = counter(result, Counters.EVENTS_SCANNED);
            partialsDropped = counter(result, Counters.PARTIALS_DROPPED);
            long candidates = counter(result, Counters.CANDIDATES);
            long written = counter(result, Counters.DETECTIONS_WRITTEN);
            duplicates = counter(result, Counters.DUPLICATES_DROPPED);

            // What the anti-join removed. Recorded rather than merely logged because a run
            // that writes nothing and a run that found nothing look identical in the
            // detections table, and only one of those is the pipeline working — this engine's
            // first cluster run derived 571 candidates and wrote 0, which is the anti-join
            // agreeing with Spark exactly, and read as a dead job until someone read the log.
            long deduped = candidates - written;

            String status = ruleset.quarantined().isEmpty() ? STATUS_SUCCESS : STATUS_DEGRADED;
            LOG.info("run {} {}: {} rows scanned, {} duplicates dropped, {} candidates,"
                            + " {} new detections written, {} already reported,"
                            + " {} partial matches dropped by the cap",
                    config.runId(), status, eventsScanned, duplicates, candidates, written,
                    deduped, partialsDropped);

            writeRuleRun(ruleRuns, ruleset, startedAt, status, snapshotId,
                    eventsScanned, written, partialsDropped, duplicates, deduped);
        } catch (Exception e) {
            LOG.error("run {} failed for report_date {}", config.runId(), config.reportDate(), e);
            // the audit row is written before rethrowing: a failed run that leaves no trace is
            // indistinguishable from a run that never happened
            // detections_deduped is null, not 0: the run died before the anti-join could say
            // how many candidates were already reported, and 0 would read as "it checked and
            // found none"
            writeRuleRun(ruleRuns, ruleset, startedAt, STATUS_FAILED, snapshotId,
                    eventsScanned, 0L, partialsDropped, duplicates, null);
            throw e;
        }
    }

    /** Builds and runs the job graph. See the class comment for what each stage costs. */
    private JobExecutionResult execute(TableLoader events, TableLoader detections,
                                       Schema scanSchema, RowType eventsRowType,
                                       Schema detectionsSchema, ScanWindow window,
                                       ScanProjection projection, Ruleset ruleset,
                                       Long snapshotId, Instant startedAt) throws Exception {
        RowType detectionsRowType = FlinkSchemaUtil.convert(detectionsSchema);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        if (config.parallelism() > 0) {
            env.setParallelism(config.parallelism());
        }

        RowDataFields fields = RowDataFields.of(eventsRowType);
        InternalTypeInfo<RowData> detectionType = InternalTypeInfo.of(detectionsRowType);
        DetectionRows rows =
                // detected_at is the run's start, not each row's wall clock: one run, one
                // answer, and a re-run cannot produce cosmetically different rows
                new DetectionRows(config.runId(), snapshotId, config.reportDate(), startedAt);

        // no watermark strategy: the ordering this job needs is produced by an explicit
        // sortPartition, not by event-time machinery, so nothing here depends on timestamps
        // being assigned to StreamRecords.
        //
        // The explicit TypeInformation is not optional. IcebergSource is generic in its
        // element type, so the three-argument fromSource cannot recover it and fails at graph
        // construction with "Type of TypeVariable 'T' ... could not be determined". Same
        // reason every operator below carries .returns(): RowData is an interface, and Flink's
        // extractor has nothing to go on.
        DataStream<RowData> scanned = env
                .fromSource(
                        EventsScan.source(events, scanSchema, window, projection, snapshotId),
                        WatermarkStrategy.noWatermarks(),
                        "iceberg:" + config.eventsTable(),
                        InternalTypeInfo.of(eventsRowType))
                .uid("events-source");

        DataStream<RowData> candidates =
                DetectionGraph.detect(scanned, fields, ruleset, rows, detectionType);

        DataStream<RowData> reportedIds = env
                .fromSource(
                        ReportedScan.source(detections, detectionsSchema, window),
                        WatermarkStrategy.noWatermarks(),
                        "iceberg:" + config.detectionsTable(),
                        InternalTypeInfo.of(FlinkSchemaUtil.convert(
                                ReportedScan.scanSchema(detectionsSchema))))
                .uid("reported-source")
                // Deliberately NOT the job's parallelism. This reads one narrow column out of
                // a handful of report_date partitions — hundreds of rows in a couple of files
                // — so at the corpus width most subtasks get no split at all and finish
                // immediately. That is not merely wasteful: the batch scheduler then drops the
                // job's slot requirement mid-run, and tasks still being deployed die with
                // "TaskExecutor has no more allocated slots for job". Hit live 2026-08-07.
                .setParallelism(1);

        DataStream<RowData> fresh = DetectionGraph.antiJoin(candidates, reportedIds, detectionType)
                .map(new Counters.Written())
                .returns(detectionType)
                .name("count-written")
                .uid("count-written");

        IcebergSink.Builder sink = IcebergSink.forRowData(fresh)
                .tableLoader(detections)
                // uidSuffix, not a generated id: it is what lets a savepoint taken by this job
                // be restored into the next version of it
                .uidSuffix("detections");
        if (config.writeParallelism() > 0) {
            sink.writeParallelism(config.writeParallelism());
        }
        sink.append();

        return await(env, "edr-detect-flink-" + config.reportDate());
    }

    /**
     * Submits and blocks for the real result, because {@code env.execute()} cannot be used
     * here.
     *
     * <p>Application mode runs {@code main} inside the JobManager through
     * {@code DetachedApplicationRunner}, which <b>hard-sets {@code execution.attached=false}</b>
     * before invoking it — a value in {@code flinkConfiguration} is overwritten, not honoured.
     * So {@code execute()} hands back a {@code DetachedJobExecutionResult}, and asking it for
     * an accumulator throws {@code InvalidProgramException} rather than returning a number.
     * That kills the run <i>after</i> the detections have already been committed, which is the
     * worst place to fail.
     *
     * <p>{@code executeAsync} yields an {@code EmbeddedJobClient} whose
     * {@code getJobExecutionResult} polls the dispatcher and returns the genuine result,
     * accumulators included. Blocking on it is also what keeps the JobManager alive: when
     * {@code main} returns, application mode tears the cluster down, so a job that has only
     * been submitted is a job that may never finish.
     */
    private static JobExecutionResult await(StreamExecutionEnvironment env, String name)
            throws Exception {
        JobClient client = env.executeAsync(name);
        return client.getJobExecutionResult().get();
    }

    /**
     * Files the audit row, through the catalog rather than as a Flink job.
     *
     * <p>See {@link RuleRunWriter} for why: a second job submitted from the same {@code main}
     * is swallowed by application mode. Writing directly is also what makes this work on the
     * failure path, where there is no cluster left to run a dataflow on.
     */
    private void writeRuleRun(TableLoader loader, Ruleset ruleset, Instant startedAt, String status,
                              Long snapshotId, long eventsScanned, long detectionsWritten,
                              long partialsDropped, long duplicatesDropped, Long detectionsDeduped) {
        try (TableLoader open = loader.clone()) {
            open.open();
            Table table = open.loadTable();
            RuleRunWriter.append(table, RuleRunWriter.record(
                    table.schema(), config.runId(), config.reportDate(), startedAt, Instant.now(),
                    status, snapshotId, ruleset, eventsScanned, detectionsWritten, partialsDropped,
                    duplicatesDropped, detectionsDeduped));
        } catch (Exception e) {
            // never let the audit write mask the real failure it is describing
            LOG.error("could not write the rule_runs row for {}", config.runId(), e);
        }
    }

    /**
     * Reads a table's live schema at submit time. The cost is that submission fails if the
     * catalog is unreachable — which is the correct failure, since a job that cannot see the
     * catalog cannot commit to it either.
     */
    private static Schema schemaOf(TableLoader table) throws Exception {
        // a clone, so the loader handed to the sink is still untouched and gets opened on the
        // TaskManagers rather than carrying this client's connection into the job graph
        try (TableLoader probe = table.clone()) {
            probe.open();
            return probe.loadTable().schema();
        }
    }

    private static RowType rowTypeOf(TableLoader table) throws Exception {
        return FlinkSchemaUtil.convert(schemaOf(table));
    }

    /** Zero rather than null for a counter no task ever touched — an empty window is not a fault. */
    private static long counter(JobExecutionResult result, String name) {
        Long value = result.getAccumulatorResult(name);
        return value == null ? 0L : value;
    }
}
