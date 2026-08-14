package com.rmtronics.edr.report;

import com.rmtronics.edr.spark.SparkRuns;
import org.apache.spark.sql.SparkSession;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/**
 * Daily customer reporting: read one detection run out of the lakehouse, render one
 * report per customer as JSON and Markdown, write them to object storage and index them
 * in Postgres.
 *
 * <p><b>Report completeness is the SLO this job is measured on</b>, and it is enforced
 * here rather than hoped for. Every customer with sensors in the window is expected to
 * get a report — including customers with zero detections, because "we found nothing" and
 * "the system was down" look identical from the customer's side and only one of them is
 * acceptable to leave unsaid. The job counts expected against written and exits non-zero
 * if a single one is missing, so a partial run pages someone instead of quietly shipping
 * four reports out of five.
 *
 * <p>A report counts as written only once both objects are in the bucket AND the index
 * row is committed: a report a serving API cannot find has not been delivered.
 */
public final class ReportJob {

    private static final System.Logger LOG = System.getLogger(ReportJob.class.getName());

    public static void main(String[] args) {
        ReportOptions options;
        try {
            options = ReportOptions.parse(args);
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.ERROR, e.getMessage());
            System.exit(2);
            return;
        }

        Credentials credentials = Credentials.fromEnv();
        if (credentials.missingDescription().isPresent()) {
            LOG.log(System.Logger.Level.ERROR,
                    "missing credentials in the environment: " + credentials.missingDescription().get());
            System.exit(2);
            return;
        }

        int failures;
        try (SparkSession spark = session(options)) {
            // before the first query, or the listener misses the stages it is meant to measure
            SparkRuns.install(spark);
            failures = run(spark, options, credentials);
        } catch (Exception e) {
            LOG.log(System.Logger.Level.ERROR, "report run failed", e);
            System.exit(1);
            return;
        }
        if (failures > 0) {
            System.exit(1);
        }
    }

    static int run(SparkSession spark, ReportOptions options, Credentials credentials) throws Exception {
        // written in a finally so a run that died still records what it cost — that is
        // precisely the run someone will want the engine numbers for
        String runId = "unresolved";
        String status = "failed";
        try {
            LakehouseReader reader = new LakehouseReader(spark, options);

            RunMetadata run = reader.resolveRun();
            runId = run.runId();
            LOG.log(System.Logger.Level.INFO, "reporting on run " + run.runId()
                    + " (status " + run.status() + ", snapshot " + run.snapshotId()
                    + ", ruleset " + run.rulesetVersion() + ")");

            Map<String, SensorHealth> health = reader.sensorHealth(run.snapshotId());
            List<DetectionRow> detections = reader.detections(run.runId());

            Map<String, List<DetectionRow>> byCustomer = new LinkedHashMap<>();
            for (DetectionRow row : detections) {
                byCustomer.computeIfAbsent(row.customerId(), c -> new ArrayList<>()).add(row);
            }

            // The event stream is the source of truth for who exists; detections only ever
            // add a customer the events query somehow missed, never define the set.
            TreeSet<String> customers = new TreeSet<>(health.keySet());
            customers.addAll(byCustomer.keySet());

            // One timestamp for the whole batch: every report from this run says it was
            // generated at the same instant, which is true and which makes reruns diffable.
            Instant generatedAt = Instant.now().truncatedTo(ChronoUnit.SECONDS);

            int written = 0;
            List<String> failed = new ArrayList<>();
            try (ReportWriter writer = ReportWriter.open(options, credentials);
                 ReportIndex index = ReportIndex.open(options, credentials)) {
                index.ensureSchema();

                for (String customer : customers) {
                    CustomerReport report = ReportAssembler.assemble(
                            customer,
                            options.reportDate(),
                            generatedAt,
                            run,
                            health.getOrDefault(customer, SensorHealth.none(customer)),
                            byCustomer.getOrDefault(customer, List.of()));

                    String jsonKey = ObjectKeys.json(options.prefix(), options.reportDate(), customer);
                    String markdownKey = ObjectKeys.markdown(options.prefix(), options.reportDate(), customer);
                    try {
                        writer.putJson(jsonKey, ReportJson.toBytes(report));
                        writer.putMarkdown(markdownKey, ReportMarkdown.toBytes(report));
                        index.upsert(report, run.runId(), jsonKey, markdownKey);
                        written++;
                        LOG.log(System.Logger.Level.INFO, "wrote s3://" + options.bucket() + "/" + jsonKey
                                + " (" + report.summary().totalDetections() + " detections, "
                                + report.pipelineStatus() + ")");
                    } catch (Exception e) {
                        // One customer's failure must not cost the other four their reports,
                        // so the loop continues and the exit code carries the verdict.
                        failed.add(customer);
                        LOG.log(System.Logger.Level.ERROR, "failed to write report for customer " + customer, e);
                    }
                }
            }

            LOG.log(System.Logger.Level.INFO, "report completeness: expected " + customers.size()
                    + ", written " + written + ", failed " + failed.size()
                    + (failed.isEmpty() ? "" : " " + failed));
            if (customers.isEmpty()) {
                // Zero customers means the events table had nothing for the window: that is a
                // pipeline failure to investigate, not a quiet success.
                LOG.log(System.Logger.Level.ERROR,
                        "no customers found for " + options.reportDate() + "; nothing was reported");
                // status stays "failed": reporting on nobody is the failure, not a clean run
                return 1;
            }
            status = failed.isEmpty() ? "success" : "degraded";
            return failed.size();
        } finally {
            SparkRuns.write(spark, options.catalog(), "edr-report", runId, status);
        }
    }

    /**
     * Iceberg catalog wiring and the S3 credentials for it come from spark-defaults in
     * the image, so this only sets what the report itself depends on. UTC is not a
     * default worth inheriting: the report window is a UTC calendar day, and a driver
     * that picked up the node's timezone would silently shift every boundary.
     */
    private static SparkSession session(ReportOptions options) {
        SparkSession.Builder builder = SparkSession.builder()
                .appName("edr-report-" + options.reportDate())
                .config("spark.sql.session.timeZone", "UTC");
        // Spark cannot substitute env vars into config, so the catalog bearer token has
        // to be applied here rather than in the SparkApplication manifest
        com.rmtronics.edr.common.CatalogToken.sparkConfig(options.catalog()).forEach(builder::config);
        return builder.getOrCreate();
    }

    private ReportJob() {
    }
}
