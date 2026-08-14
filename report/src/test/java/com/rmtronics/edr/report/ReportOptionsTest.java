package com.rmtronics.edr.report;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The CLI is the deployment interface: a CronJob spec that drifts from these defaults
 * writes reports into a bucket nobody reads, silently and successfully.
 */
class ReportOptionsTest {

    @Test
    void reportDateIsTheOnlyRequiredFlag() {
        ReportOptions options = ReportOptions.parse(new String[]{"--report-date", "2026-08-01"});

        assertEquals(LocalDate.parse("2026-08-01"), options.reportDate());
        assertNull(options.runId());
        assertEquals("lakehouse", options.catalog());
        assertEquals("reports", options.bucket());
        assertEquals("daily", options.prefix());
        assertEquals("https://truenas.example.com:9000", options.s3Endpoint());
        assertEquals("us-east-1", options.s3Region());
        assertEquals("jdbc:postgresql://reports-pg-rw.primary.svc.cluster.local:5432/reports",
                options.pgUrl());
        assertEquals("reports", options.pgUser());
    }

    @Test
    void bothFlagStylesParse() {
        ReportOptions spaced = ReportOptions.parse(new String[]{
                "--report-date", "2026-08-01", "--run-id", "run-7", "--catalog", "other"});
        ReportOptions equals = ReportOptions.parse(new String[]{
                "--report-date=2026-08-01", "--run-id=run-7", "--catalog=other"});

        assertEquals(spaced, equals);
        assertEquals("run-7", spaced.runId());
    }

    @Test
    void anAbsentDateMeansYesterdayUtc() {
        // the scheduled DAG supplies no date — its template carries no Jinja, because
        // Airflow 3 manual runs have no logical_date for a macro to resolve
        LocalDate yesterday = LocalDate.now(java.time.ZoneOffset.UTC).minusDays(1);
        assertEquals(yesterday, ReportOptions.parse(new String[]{}).reportDate());
        assertEquals(yesterday, ReportOptions.parse(new String[]{"--catalog", "x"}).reportDate());
    }

    @Test
    void aMalformedDateStillFailsLoudly() {
        // defaulting must not soften a typo into silently reporting on the wrong day
        assertThrows(RuntimeException.class,
                () -> ReportOptions.parse(new String[]{"--report-date", "yesterday"}));
        assertThrows(RuntimeException.class,
                () -> ReportOptions.parse(new String[]{"--report-date"}));
    }

    @Test
    void theWindowIsAUtcCalendarDay() {
        ReportOptions options = ReportOptions.parse(new String[]{"--report-date", "2026-08-01"});

        assertEquals(Instant.parse("2026-08-01T00:00:00Z"), options.windowStart());
        assertEquals(Instant.parse("2026-08-02T00:00:00Z"), options.windowEnd());
    }

    @Test
    void tableNamesAreCatalogQualified() {
        ReportOptions options = ReportOptions.parse(
                new String[]{"--report-date", "2026-08-01", "--catalog", "dr"});

        assertEquals("dr.edr.detections", options.table("edr.detections"));
    }

    @Test
    void minioKeyNamesAreAcceptedAsWellAsAwsOnes() {
        Credentials aws = Credentials.from(Map.of(
                "AWS_ACCESS_KEY_ID", "a", "AWS_SECRET_ACCESS_KEY", "b", "PGPASSWORD", "c"));
        Credentials minio = Credentials.from(Map.of(
                "MINIO_ACCESS_KEY", "a", "MINIO_SECRET_KEY", "b", "PGPASSWORD", "c"));

        assertEquals(aws, minio);
        assertTrue(aws.missingDescription().isEmpty());
    }

    @Test
    void missingCredentialsAreNamedButNeverPrinted() {
        Credentials partial = Credentials.from(
                Map.of("AWS_ACCESS_KEY_ID", "AKIA-not-a-real-key", "PGPASSWORD", "hunter2"));

        assertFalse(partial.hasS3());
        assertTrue(partial.missingDescription().orElseThrow().contains("AWS_SECRET_ACCESS_KEY"));
        // a stray log line that interpolates the record must not leak either value
        assertFalse(partial.toString().contains("hunter2"), partial.toString());
        assertFalse(partial.toString().contains("AKIA"), partial.toString());
    }
}
