package com.rmtronics.edr.detect.flink;

import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.time.LocalDate;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DetectConfigTest {

    @Test
    void defaultsAreTheLiveClusterSoAnUnconfiguredRunReachesIt() {
        DetectConfig config = DetectConfig.from(new String[]{});

        assertEquals(Path.of("/opt/rules"), config.rulesDir());
        assertEquals("edr", config.catalogName());
        assertEquals("edr.events", config.eventsTable());
        assertEquals("edr.detections", config.detectionsTable());
        assertEquals("edr.rule_runs", config.ruleRunsTable());
        assertEquals(10_000, config.maxPartials());
        assertEquals(0, config.parallelism());
    }

    /**
     * Yesterday UTC, matching detect-spark and the report job: the Airflow templates carry no
     * Jinja because a date macro is undefined for a manually triggered run in Airflow 3 and
     * fails the task at render time.
     */
    @Test
    void reportDateDefaultsToYesterdayUtc() {
        assertEquals(LocalDate.now(ZoneOffset.UTC).minusDays(1),
                DetectConfig.from(new String[]{}).reportDate());
    }

    /** Defaulting must not soften a typo into silently reporting on the wrong day. */
    @Test
    void aMalformedReportDateFailsRatherThanDefaulting() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> DetectConfig.from(new String[]{"--report-date", "2026-13-45"}));

        assertTrue(thrown.getMessage().contains("2026-13-45"), thrown.getMessage());
    }

    @Test
    void anEmptyReportDateStillDefaults() {
        assertEquals(LocalDate.now(ZoneOffset.UTC).minusDays(1), DetectConfig.reportDate("  "));
    }

    /**
     * The run id is engine-qualified so edr.rule_runs can tell a Flink run from a Spark run of
     * the same date. Detections stay comparable regardless, because detection_id is derived
     * from the finding rather than from the run.
     */
    @Test
    void runIdIsDeterministicAndNamesTheEngine() {
        assertEquals("detect-flink-2026-08-05",
                DetectConfig.from(new String[]{"--report-date", "2026-08-05"}).runId());
    }

    @Test
    void anExplicitRunIdWins() {
        assertEquals("backfill-7", DetectConfig.from(
                new String[]{"--report-date", "2026-08-05", "--run-id", "backfill-7"}).runId());
    }

    /** A typo'd flag silently ignored looks exactly like a deployment running the wrong catalog. */
    @Test
    void anUnknownFlagFailsLoudly() {
        assertThrows(IllegalArgumentException.class,
                () -> DetectConfig.from(new String[]{"--catalogue-uri", "http://nope"}));
    }

    @Test
    void aFlagWithoutAValueFailsLoudly() {
        assertThrows(IllegalArgumentException.class,
                () -> DetectConfig.from(new String[]{"--report-date"}));
    }

    @Test
    void aPositionalArgumentFailsLoudly() {
        assertThrows(IllegalArgumentException.class, () -> DetectConfig.from(new String[]{"2026-08-05"}));
    }

    @Test
    void maxPartialsMustBePositive() {
        assertThrows(IllegalArgumentException.class,
                () -> DetectConfig.from(new String[]{"--max-partials", "0"}));
    }

    @Test
    void catalogPropertiesCarryTheMinioAndLakekeeperSettings() {
        var properties = DetectConfig.from(new String[]{"--catalog-token", "secret"})
                .catalog().properties();

        assertEquals("true", properties.get("s3.path-style-access"));
        assertEquals("vended-credentials", properties.get("header.X-Iceberg-Access-Delegation"));
        // the zstd trap: without this the job fails at submit before reading an event
        assertEquals("gzip", properties.get("header.Accept-Encoding"));
        assertEquals("secret", properties.get("token"));
    }

    @Test
    void aBlankTokenIsOmittedRatherThanSentEmpty() {
        assertTrue(DetectConfig.from(new String[]{}).catalog().properties().get("token") == null);
    }
}
