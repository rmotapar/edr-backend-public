package com.rmtronics.edr.report;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The assembly rules a customer could dispute: what is counted, what is suppressed, what
 * order it appears in, and whether we are entitled to call the day complete.
 */
class ReportAssemblerTest {

    @Test
    void countsBySeverityInUrgencyOrderAndOmitsEmptySeverities() {
        CustomerReport report = Fixtures.report(List.of(
                Fixtures.detection("d1", "R-0002", "high", Instant.parse("2026-08-01T03:00:00Z")),
                Fixtures.detection("d2", "R-0003", "critical", Instant.parse("2026-08-01T04:00:00Z")),
                Fixtures.detection("d3", "R-0002", "high", Instant.parse("2026-08-01T05:00:00Z"))));

        assertEquals(3, report.summary().totalDetections());
        assertEquals(Map.of("critical", 1, "high", 2), report.summary().bySeverity());
        // urgency order, not alphabetical, and no zero-valued medium/low
        assertEquals(List.of("critical", "high"), List.copyOf(report.summary().bySeverity().keySet()));
    }

    @Test
    void ordersDetectionsBySeverityThenNewestFirst() {
        CustomerReport report = Fixtures.report(List.of(
                Fixtures.detection("d1", "R-0002", "high", Instant.parse("2026-08-01T03:00:00Z")),
                Fixtures.detection("d2", "R-0003", "critical", Instant.parse("2026-08-01T01:00:00Z")),
                Fixtures.detection("d3", "R-0002", "high", Instant.parse("2026-08-01T09:00:00Z"))));

        assertEquals(List.of("d2", "d3", "d1"),
                report.detections().stream().map(DetectionRow::detectionId).toList());
    }

    @Test
    void carriesSensorCoverageAndRunProvenance() {
        CustomerReport report = Fixtures.report(List.of());

        assertEquals(48211, report.summary().sensorsReporting());
        assertEquals(37, report.summary().sensorsSilentGt24h());
        assertEquals(Fixtures.RULESET, report.rulesetVersion());
        assertEquals(Fixtures.WATERMARK, report.dataCompleteThrough());
    }

    @Test
    void zeroDetectionReportStillShipsAndIsComplete() {
        CustomerReport report = Fixtures.report(List.of());

        assertEquals(0, report.summary().totalDetections());
        assertEquals(List.of(), report.detections());
        assertEquals(Map.of(), report.summary().bySeverity());
        // The distinction the whole report exists to make: nothing found, system healthy.
        assertEquals(PipelineStatus.COMPLETE, report.pipelineStatus());
        assertNull(report.pipelineStatusReason());
    }

    @Test
    void suppressesShadowDetectionsEvenIfTheQueryLetThemThrough() {
        CustomerReport report = Fixtures.report(List.of(
                Fixtures.detection("d1", "R-0002", "high", Instant.parse("2026-08-01T03:00:00Z")),
                Fixtures.detection("d2", "R-0099", "critical", Instant.parse("2026-08-01T04:00:00Z"),
                        Fixtures.CUSTOMER, true)));

        assertEquals(List.of("d1"), report.detections().stream().map(DetectionRow::detectionId).toList());
        assertEquals(Map.of("high", 1), report.summary().bySeverity());
    }

    @Test
    void neverLeaksAnotherCustomersDetections() {
        CustomerReport report = Fixtures.report(List.of(
                Fixtures.detection("d1", "R-0002", "high", Instant.parse("2026-08-01T03:00:00Z")),
                Fixtures.detection("d2", "R-0002", "critical", Instant.parse("2026-08-01T04:00:00Z"),
                        "cust-b", false)));

        assertEquals(List.of("d1"), report.detections().stream().map(DetectionRow::detectionId).toList());
    }

    @Test
    void unknownSeverityIsCountedAndSortsLast() {
        CustomerReport report = Fixtures.report(List.of(
                Fixtures.detection("d1", "R-0002", "spicy", Instant.parse("2026-08-01T03:00:00Z")),
                Fixtures.detection("d2", "R-0003", "low", Instant.parse("2026-08-01T04:00:00Z"))));

        assertEquals(List.of("low", "spicy"), List.copyOf(report.summary().bySeverity().keySet()));
        assertEquals(List.of("d2", "d1"),
                report.detections().stream().map(DetectionRow::detectionId).toList());
    }

    @Test
    void watermarkInsideTheDayMakesTheReportPartialWithAReason() {
        CustomerReport report = ReportAssembler.assemble(
                Fixtures.CUSTOMER, Fixtures.REPORT_DATE, Fixtures.GENERATED_AT, Fixtures.lateRun(),
                new SensorHealth(Fixtures.CUSTOMER, 10, 0), List.of());

        assertEquals(PipelineStatus.PARTIAL, report.pipelineStatus());
        String reason = report.pipelineStatusReason();
        assertNotNull(reason);
        assertTrue(reason.contains("2026-08-01T22:40:00Z"), reason);
        assertTrue(reason.contains("1h20m"), reason);
        assertTrue(reason.contains("2026-08-02T00:00:00Z"), reason);
    }

    @Test
    void aWatermarkPastMidnightClosesTheDay() {
        assertEquals(PipelineStatus.COMPLETE,
                ReportAssembler.status(Fixtures.completeRun(), Fixtures.REPORT_DATE).status());
    }

    @Test
    void missingWatermarkIsPartialBecauseCompletenessCannotBeAsserted() {
        RunMetadata run = new RunMetadata(Fixtures.RUN_ID, Fixtures.RULESET, 1L, "SUCCESS", null);

        ReportAssembler.StatusDecision decision = ReportAssembler.status(run, Fixtures.REPORT_DATE);

        assertEquals(PipelineStatus.PARTIAL, decision.status());
        assertTrue(decision.reason().contains("no ingest watermark"), decision.reason());
    }

    @Test
    void aFailedRunIsPartialEvenWithAHealthyWatermark() {
        RunMetadata run = new RunMetadata(
                Fixtures.RUN_ID, Fixtures.RULESET, 1L, "FAILED", Fixtures.WATERMARK);

        ReportAssembler.StatusDecision decision = ReportAssembler.status(run, Fixtures.REPORT_DATE);

        assertEquals(PipelineStatus.PARTIAL, decision.status());
        assertTrue(decision.reason().contains("FAILED"), decision.reason());
    }

    @Test
    void aMissingRunRowStillProducesAReport() {
        CustomerReport report = ReportAssembler.assemble(
                Fixtures.CUSTOMER, Fixtures.REPORT_DATE, Fixtures.GENERATED_AT,
                RunMetadata.missing(null), SensorHealth.none(Fixtures.CUSTOMER), List.of());

        assertEquals(PipelineStatus.PARTIAL, report.pipelineStatus());
        assertNotNull(report.pipelineStatusReason());
    }
}
