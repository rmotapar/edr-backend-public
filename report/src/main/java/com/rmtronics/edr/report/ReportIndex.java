package com.rmtronics.edr.report;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.ZoneOffset;
import java.util.Properties;

/**
 * The Postgres index over the reports in object storage. The objects are the report; this
 * table only says which ones exist and what is in them, so a serving API can answer
 * "list my reports" and "what changed yesterday" without a LIST against the bucket and
 * without opening a single JSON blob. The API itself is out of scope here — the schema is
 * shaped for it, not by it.
 *
 * <p><b>Idempotence is a primary-key decision.</b> The natural key of a report is
 * (customer_id, report_date) — a customer has exactly one report for a day, whatever it
 * took to produce it. Making that the primary key and upserting means re-running a report
 * date after a bad rule deploy or a late-data backfill converges on one row instead of
 * accumulating history; run_id then records which run won. Reruns are routine in this
 * system (the daily job re-reads an overlapping window), so "rerun-safe" has to be
 * structural, not a runbook step.
 */
public final class ReportIndex implements AutoCloseable {

    public static final String TABLE = "report_index";

    /**
     * Created by the job rather than by a migration tool: this is one table owned by one
     * writer, and a CronJob that provisions its own sink is one less deployment ordering
     * constraint. Anything with a second writer would get a real migration story.
     */
    public static final String CREATE_TABLE_SQL = """
            CREATE TABLE IF NOT EXISTS report_index (
              customer_id      TEXT        NOT NULL,
              report_date      DATE        NOT NULL,
              run_id           TEXT,
              json_key         TEXT        NOT NULL,
              markdown_key     TEXT        NOT NULL,
              total_detections INTEGER     NOT NULL,
              by_severity      JSONB       NOT NULL DEFAULT '{}'::jsonb,
              pipeline_status  TEXT        NOT NULL,
              generated_at     TIMESTAMPTZ NOT NULL,
              ruleset_version  TEXT,
              PRIMARY KEY (customer_id, report_date))""";

    /**
     * The PK already serves the tenant-scoped query (customer, then date range). This
     * index serves the operator-scoped one — "did every customer get yesterday's report"
     * — which is exactly the completeness SLO this job is measured on.
     */
    public static final String CREATE_INDEX_SQL =
            "CREATE INDEX IF NOT EXISTS report_index_report_date_idx ON report_index (report_date)";

    /** by_severity is bound as text and cast, so one bind parameter carries the whole map. */
    public static final String UPSERT_SQL = """
            INSERT INTO report_index (
              customer_id, report_date, run_id, json_key, markdown_key,
              total_detections, by_severity, pipeline_status, generated_at, ruleset_version)
            VALUES (?, ?, ?, ?, ?, ?, CAST(? AS JSONB), ?, ?, ?)
            ON CONFLICT (customer_id, report_date) DO UPDATE SET
              run_id           = EXCLUDED.run_id,
              json_key         = EXCLUDED.json_key,
              markdown_key     = EXCLUDED.markdown_key,
              total_detections = EXCLUDED.total_detections,
              by_severity      = EXCLUDED.by_severity,
              pipeline_status  = EXCLUDED.pipeline_status,
              generated_at     = EXCLUDED.generated_at,
              ruleset_version  = EXCLUDED.ruleset_version""";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final Connection connection;

    public ReportIndex(Connection connection) {
        this.connection = connection;
    }

    public static ReportIndex open(ReportOptions options, Credentials credentials) throws SQLException {
        Properties properties = new Properties();
        properties.setProperty("user", options.pgUser());
        properties.setProperty("password", credentials.pgPassword());
        // The password lives only in this Properties object; the URL is logged, the properties never are.
        return new ReportIndex(DriverManager.getConnection(options.pgUrl(), properties));
    }

    public void ensureSchema() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(CREATE_TABLE_SQL);
            statement.execute(CREATE_INDEX_SQL);
        }
    }

    public void upsert(CustomerReport report, String runId, String jsonKey, String markdownKey)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(UPSERT_SQL)) {
            statement.setString(1, report.customerId());
            statement.setObject(2, report.reportDate());
            statement.setString(3, runId);
            statement.setString(4, jsonKey);
            statement.setString(5, markdownKey);
            statement.setInt(6, report.summary().totalDetections());
            statement.setString(7, severityJson(report));
            statement.setString(8, report.pipelineStatus().name());
            statement.setObject(9, report.generatedAt().atOffset(ZoneOffset.UTC));
            statement.setString(10, report.rulesetVersion());
            statement.executeUpdate();
        }
    }

    /** Severity counts as a JSONB object: queryable per severity without a column per severity. */
    static String severityJson(CustomerReport report) {
        ObjectNode node = MAPPER.createObjectNode();
        report.summary().bySeverity().forEach(node::put);
        return node.toString();
    }

    @Override
    public void close() throws SQLException {
        connection.close();
    }
}
