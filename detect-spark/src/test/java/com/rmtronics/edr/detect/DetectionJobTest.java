package com.rmtronics.edr.detect;

import com.rmtronics.edr.common.Tables;
import com.rmtronics.edr.detect.core.ScanWindow;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Catalog qualification, tested on its own because the failure it prevents is the worst
 * kind: a run that succeeds against the wrong region and reports nothing wrong.
 */
class DetectionJobTest {

    private static DetectionJob job(String catalog) {
        return new DetectionJob(null, new JobOptions(
                ScanWindow.forReportDate(LocalDate.of(2026, 8, 5)), java.nio.file.Path.of("/opt/rules"),
                "detect-2026-08-05", catalog, 10_000, false, null));
    }

    /**
     * The regression that motivated {@link Tables#ALL}: {@code spark_runs} was added to
     * {@code ALL_DDL} and not to the hardcoded rewrite list inside {@code qualify}, so its
     * CREATE went out as {@code edr.spark_runs} with no catalog. Against the primary
     * catalog that is invisible — it is the session default — and against the DR catalog
     * it would have created the table in the wrong region without an error.
     *
     * <p>Written over ALL_DDL rather than over a list of names so that adding a table and
     * forgetting the rewrite fails here, not in production.
     */
    @Test
    void everyStatementInTheBootstrapIsFullyQualified() {
        DetectionJob job = job("dr");

        for (String ddl : Tables.ALL_DDL) {
            String out = job.qualify(ddl);
            for (String table : Tables.ALL) {
                assertFalse(out.matches("(?s).*(?<!dr\\.)" + java.util.regex.Pattern.quote(table) + ".*"),
                        "unqualified " + table + " survived in: " + out);
            }
        }
    }

    /**
     * The same property for the statements {@code bootstrap} issues <em>after</em> ALL_DDL.
     * They are a separate array precisely because they are not idempotent, and a separate
     * array is exactly how {@code spark_runs} slipped through the first time.
     */
    @Test
    void everyColumnAdditionIsFullyQualifiedToo() {
        DetectionJob job = job("dr");

        for (Tables.Addition addition : Tables.ADDITIONS) {
            String out = job.qualify(addition.ddl());
            for (String table : Tables.ALL) {
                assertFalse(out.matches("(?s).*(?<!dr\\.)" + java.util.regex.Pattern.quote(table) + ".*"),
                        "unqualified " + table + " survived in: " + out);
            }
        }
    }

    @Test
    void everyTableWithDdlIsAlsoInTheRewriteList() {
        for (String table : Tables.ALL) {
            assertTrue(java.util.Arrays.stream(Tables.ALL_DDL).anyMatch(d -> d.contains(table)),
                    table + " is in Tables.ALL but no DDL creates it");
        }
        // and the other direction: a CREATE for a table nothing rewrites
        for (String ddl : Tables.ALL_DDL) {
            if (!ddl.startsWith("CREATE TABLE")) {
                continue;
            }
            assertTrue(java.util.Arrays.stream(Tables.ALL).anyMatch(ddl::contains),
                    "a CREATE TABLE names a table missing from Tables.ALL: " + ddl);
        }
    }

    @Test
    void qualifiesEveryTableInTheSharedDdl() {
        String ddl = job("lakehouse").qualify(Tables.CREATE_DETECTIONS);

        assertTrue(ddl.contains("CREATE TABLE IF NOT EXISTS lakehouse.edr.detections"));
        assertFalse(ddl.contains(" edr.detections"), ddl);
    }

    @Test
    void qualifiesTheAlterStatementToo() {
        assertEquals(
                "ALTER TABLE dr.edr.events WRITE LOCALLY ORDERED BY customer_id, sensor_id, event_timestamp",
                job("dr").qualify(Tables.SORT_EVENTS));
    }

    @Test
    void aSecondPassDoesNotDoubleQualify() {
        // guards the obvious bug: replacing "edr.events" inside "dr.edr.events"
        DetectionJob job = job("dr");

        assertEquals(job.qualify(Tables.SORT_EVENTS), job.qualify(Tables.SORT_EVENTS));
        assertFalse(job.qualify(Tables.SORT_EVENTS).contains("dr.edr.dr.edr"));
    }

    @Test
    void leavesColumnNamesAlone() {
        // event_class and the column list must survive verbatim; only table names change
        String ddl = job("lakehouse").qualify(Tables.CREATE_EVENTS);

        assertTrue(ddl.contains("PARTITIONED BY (days(event_timestamp), event_class)"));
        assertTrue(ddl.contains("CREATE TABLE IF NOT EXISTS lakehouse.edr.events"));
    }
}
