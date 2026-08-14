package com.rmtronics.edr.detect;

import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A daily job is invoked by a CronJob nobody watches, so a bad flag has to fail at
 * startup with a message that names the flag — not five minutes later inside a scan.
 */
class JobOptionsTest {

    @Test
    void defaultsCoverEverythingButTheDate() {
        JobOptions options = JobOptions.parse(new String[]{"--report-date", "2026-08-05"});

        assertEquals(LocalDate.of(2026, 8, 5), options.reportDate());
        assertEquals(Path.of("/opt/rules"), options.rulesDir());
        assertEquals("detect-2026-08-05", options.runId());
        assertEquals("lakehouse", options.catalog());
        assertEquals(10_000, options.maxPartials());
        assertFalse(options.bootstrapDdl());
        assertNull(options.sensorId());
    }

    @Test
    void sensorScopeIsOptionalAndScopesTheRunId() {
        JobOptions options = JobOptions.parse(new String[]{
                "--report-date", "2026-08-05",
                "--sensor-id", "26AB1E43-8C5F-4D3A-9E01-7C44F00A2B19"});

        assertEquals("26AB1E43-8C5F-4D3A-9E01-7C44F00A2B19", options.sensorId());
        // a scoped run must never share the daily run's audit identity: rule_runs would
        // otherwise show a whole-fleet run whose events_scanned covers one sensor
        assertEquals("detect-2026-08-05-sensor-26AB1E43-8C5F-4D3A-9E01-7C44F00A2B19",
                options.runId());
    }

    @Test
    void blankSensorIdMeansUnscoped() {
        // the on-demand Airflow template always renders --sensor-id=<value>, so an empty
        // value has to mean "whole fleet", exactly as if the flag were absent
        JobOptions options = JobOptions.parse(new String[]{
                "--report-date=2026-08-05", "--sensor-id="});

        assertNull(options.sensorId());
        assertEquals("detect-2026-08-05", options.runId());
    }

    @Test
    void explicitRunIdBeatsTheSensorScopedDefault() {
        JobOptions options = JobOptions.parse(new String[]{
                "--report-date", "2026-08-05",
                "--sensor-id", "26AB1E43-8C5F-4D3A-9E01-7C44F00A2B19",
                "--run-id", "replay-42"});

        assertEquals("replay-42", options.runId());
    }

    @Test
    void acceptsBothFlagForms() {
        JobOptions spaced = JobOptions.parse(new String[]{
                "--report-date", "2026-08-05", "--catalog", "dr", "--max-partials", "50"});
        JobOptions joined = JobOptions.parse(new String[]{
                "--report-date=2026-08-05", "--catalog=dr", "--max-partials=50"});

        assertEquals(spaced, joined);
        assertEquals("dr", joined.catalog());
        assertEquals(50, joined.maxPartials());
    }

    @Test
    void bootstrapDdlStandsAlone() {
        JobOptions options = JobOptions.parse(new String[]{
                "--report-date", "2026-08-05", "--bootstrap-ddl", "--rules-dir", "/rules"});

        assertTrue(options.bootstrapDdl());
        assertEquals(Path.of("/rules"), options.rulesDir());
    }

    @Test
    void reportDateDefaultsToYesterdayUtc() {
        // the Airflow template that submits this job carries no Jinja, so the job itself
        // has to know what "the daily run" means
        JobOptions options = JobOptions.parse(new String[]{"--catalog", "lakehouse"});
        assertEquals(java.time.LocalDate.now(java.time.ZoneOffset.UTC).minusDays(1),
                options.reportDate());
        assertEquals("detect-" + options.reportDate(), options.runId());
    }

    @Test
    void rejectsNonIsoReportDate() {
        assertTrue(assertThrows(IllegalArgumentException.class,
                () -> JobOptions.parse(new String[]{"--report-date", "05/08/2026"}))
                .getMessage().contains("is not an ISO date"));
    }

    @Test
    void rejectsUnknownFlagRatherThanIgnoringIt() {
        // a silently ignored --catalogue would have run against the wrong region
        assertTrue(assertThrows(IllegalArgumentException.class,
                () -> JobOptions.parse(new String[]{"--report-date", "2026-08-05", "--catalogue", "dr"}))
                .getMessage().contains("unknown flag"));
    }

    @Test
    void rejectsFlagWithoutValue() {
        assertTrue(assertThrows(IllegalArgumentException.class,
                () -> JobOptions.parse(new String[]{"--report-date"}))
                .getMessage().contains("needs a value"));
    }

    @Test
    void rejectsNonPositiveMaxPartials() {
        assertThrows(IllegalArgumentException.class,
                () -> JobOptions.parse(new String[]{"--report-date", "2026-08-05", "--max-partials", "0"}));
    }

    // ---- the explicit window: "what just landed", rather than "the day that just closed" ----

    @Test
    void windowEndAndHoursReplaceTheDailyWindow() {
        JobOptions options = JobOptions.parse(new String[]{
                "--window-end", "2026-08-10T18:00:00Z", "--window-hours", "2"});

        assertEquals(Instant.parse("2026-08-10T16:00:00Z"), options.window().startInclusive());
        assertEquals(Instant.parse("2026-08-10T18:00:00Z"), options.window().endExclusive());
        // the report date is the window's, not today's: a run filed under a day it did not
        // read is the failure the whole audit row exists to prevent
        assertEquals(LocalDate.of(2026, 8, 10), options.reportDate());
    }

    @Test
    void windowedRunIdSaysWhatItActuallyCovered() {
        JobOptions options = JobOptions.parse(new String[]{
                "--window-end", "2026-08-10T18:30:00Z", "--window-hours", "6"});

        // same reasoning as the sensor scope: rule_runs must never show a 6h scan under the
        // id of the nightly's 72h one, because the two rows are read as the same question
        assertEquals("detect-2026-08-10-w6h-20260810T1830", options.runId());
    }

    @Test
    void eitherWindowFlagAloneTurnsTheWindowOn() {
        JobOptions hoursOnly = JobOptions.parse(new String[]{"--window-hours", "3"});
        assertEquals(3, hoursOnly.window().duration().toHours());

        JobOptions endOnly = JobOptions.parse(new String[]{"--window-end", "2026-08-10T18:00:00Z"});
        assertEquals(JobOptions.DEFAULT_WINDOW_HOURS, (int) endOnly.window().duration().toHours());
    }

    @Test
    void blankWindowEndMeansNow() {
        // the Airflow template renders --window-end=<value> unconditionally, so an empty
        // form field arrives as an empty string rather than as an absent flag
        JobOptions options = JobOptions.parse(new String[]{"--window-end=", "--window-hours=2"});

        assertTrue(Duration.between(options.window().endExclusive(), Instant.now()).abs().toMinutes() < 1);
    }

    @Test
    void theTemplatesEveryFieldBlankRenderIsTheDailyRun() {
        // exactly what edr-detection-ondemand.yaml emits when the operator fills in nothing.
        // If blank did not collapse to absent, this would either fail on an unparseable date
        // or silently turn the window on and scan two hours instead of the day.
        JobOptions options = JobOptions.parse(new String[]{
                "--report-date=", "--window-end=", "--window-hours=", "--sensor-id="});

        assertEquals(LocalDate.now(java.time.ZoneOffset.UTC).minusDays(1), options.reportDate());
        assertEquals(72, options.window().duration().toHours());
        assertNull(options.sensorId());
        assertEquals("detect-" + options.reportDate(), options.runId());
    }

    @Test
    void aBlankWindowFlagDoesNotTurnTheWindowOnAlongsideAReportDate() {
        // the windowed and dated renders differ only in which fields are blank, so a blank
        // window flag must not trip the mutual-exclusion guard on an ordinary dated run
        JobOptions options = JobOptions.parse(new String[]{
                "--report-date=2026-08-05", "--window-end=", "--window-hours="});

        assertEquals(LocalDate.of(2026, 8, 5), options.reportDate());
        assertEquals(72, options.window().duration().toHours());
    }

    @Test
    void windowEndingAtMidnightFilesUnderTheDayItRead() {
        JobOptions options = JobOptions.parse(new String[]{
                "--window-end", "2026-08-11T00:00:00Z", "--window-hours", "2"});

        // the last instant read is 23:59:59.999… on the 10th; filing under the 11th would
        // report a day this run never opened a partition for
        assertEquals(LocalDate.of(2026, 8, 10), options.reportDate());
    }

    @Test
    void refusesReportDateCombinedWithAWindow() {
        // resolving this by precedence would let the audit row name a date the run did not
        // scan — the one thing rule_runs must never do
        assertTrue(assertThrows(IllegalArgumentException.class,
                () -> JobOptions.parse(new String[]{
                        "--report-date", "2026-08-05", "--window-hours", "2"}))
                .getMessage().contains("cannot be combined"));
    }

    @Test
    void rejectsWindowLongerThanTheDailyRunWouldCover() {
        assertTrue(assertThrows(IllegalArgumentException.class,
                () -> JobOptions.parse(new String[]{"--window-hours", "73"}))
                .getMessage().contains("between 1 and 72"));
        assertThrows(IllegalArgumentException.class,
                () -> JobOptions.parse(new String[]{"--window-hours", "0"}));
    }

    @Test
    void rejectsNonIsoWindowEnd() {
        assertTrue(assertThrows(IllegalArgumentException.class,
                () -> JobOptions.parse(new String[]{"--window-end", "2026-08-10 18:00"}))
                .getMessage().contains("is not an ISO-8601 instant"));
    }

    @Test
    void aWindowedRunCanStillBeScopedToOneSensor() {
        JobOptions options = JobOptions.parse(new String[]{
                "--window-end", "2026-08-10T18:00:00Z", "--window-hours", "2",
                "--sensor-id", "26AB1E43-8C5F-4D3A-9E01-7C44F00A2B19"});

        assertEquals("detect-2026-08-10-w2h-20260810T1800-sensor-26AB1E43-8C5F-4D3A-9E01-7C44F00A2B19",
                options.runId());
    }
}
