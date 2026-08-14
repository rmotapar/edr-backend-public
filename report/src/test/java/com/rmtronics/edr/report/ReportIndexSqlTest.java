package com.rmtronics.edr.report;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Asserts on the generated SQL rather than executing it: no live Postgres in the unit
 * suite, and the property that matters — a re-run converging on one row instead of
 * duplicating — is visible in the statement's shape.
 */
class ReportIndexSqlTest {

    private static String squash(String sql) {
        return sql.replaceAll("\\s+", " ").trim();
    }

    @Test
    void theNaturalKeyOfAReportIsCustomerPlusDate() {
        assertTrue(squash(ReportIndex.CREATE_TABLE_SQL)
                        .contains("PRIMARY KEY (customer_id, report_date)"),
                ReportIndex.CREATE_TABLE_SQL);
    }

    @Test
    void tableCreationIsSafeToRepeat() {
        assertTrue(ReportIndex.CREATE_TABLE_SQL.startsWith("CREATE TABLE IF NOT EXISTS report_index"));
        assertTrue(ReportIndex.CREATE_INDEX_SQL.contains("CREATE INDEX IF NOT EXISTS"));
    }

    @Test
    void upsertIsIdempotentOnTheNaturalKey() {
        String sql = squash(ReportIndex.UPSERT_SQL);

        assertTrue(sql.contains("ON CONFLICT (customer_id, report_date) DO UPDATE SET"), sql);
        // no DO NOTHING: a re-run must refresh the row, not silently keep the stale one
        assertTrue(!sql.contains("DO NOTHING"), sql);
        for (String column : List.of("run_id", "json_key", "markdown_key", "total_detections",
                "by_severity", "pipeline_status", "generated_at", "ruleset_version")) {
            assertTrue(sql.contains(column + " = EXCLUDED." + column),
                    "upsert does not refresh " + column + ": " + sql);
        }
    }

    @Test
    void everyIndexedColumnHasExactlyOneBindParameter() {
        String sql = squash(ReportIndex.UPSERT_SQL);
        String values = sql.substring(sql.indexOf("VALUES ("), sql.indexOf("ON CONFLICT"));

        assertEquals(10, values.chars().filter(c -> c == '?').count(), values);
        // the severity map travels as one JSONB value, not a column per severity name
        assertTrue(values.contains("CAST(? AS JSONB)"), values);
    }

    @Test
    void severityCountsSerialiseAsAJsonObject() {
        CustomerReport report = Fixtures.report(List.of(
                Fixtures.detection("d1", "R-0003", "critical", Instant.parse("2026-08-01T04:00:00Z")),
                Fixtures.detection("d2", "R-0002", "high", Instant.parse("2026-08-01T03:00:00Z")),
                Fixtures.detection("d3", "R-0002", "high", Instant.parse("2026-08-01T02:00:00Z"))));

        assertEquals("{\"critical\":1,\"high\":2}", ReportIndex.severityJson(report));
    }

    @Test
    void aZeroDetectionReportIndexesAsAnEmptyObjectNotNull() {
        assertEquals("{}", ReportIndex.severityJson(Fixtures.report(List.of())));
    }
}
