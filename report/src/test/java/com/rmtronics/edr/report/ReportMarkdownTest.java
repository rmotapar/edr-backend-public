package com.rmtronics.edr.report;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The human rendering. The assertions worth having are not "it contains the word
 * detections" but that the two renderings agree on the numbers and that the zero case
 * says which zero it is.
 */
class ReportMarkdownTest {

    @Test
    void headerLeadsWithCompletenessBeforeFindings() {
        String markdown = ReportMarkdown.render(Fixtures.report(List.of(
                Fixtures.detection("d1", "R-0002", "high", Instant.parse("2026-08-01T03:00:00Z")))));

        assertTrue(markdown.startsWith("# EDR daily detection report — 2026-08-01"), markdown);
        assertTrue(markdown.contains("**Customer:** cust-a"), markdown);
        assertTrue(markdown.contains("**Pipeline status:** COMPLETE"), markdown);
        assertTrue(markdown.contains("**Data complete through:** 2026-08-02T00:14:00Z"), markdown);
        assertTrue(markdown.contains("**Ruleset version:** " + Fixtures.RULESET), markdown);
        assertTrue(markdown.indexOf("Pipeline status") < markdown.indexOf("## Detections"), markdown);
    }

    @Test
    void summaryNumbersMatchTheJson() {
        CustomerReport report = Fixtures.report(List.of(
                Fixtures.detection("d1", "R-0003", "critical", Instant.parse("2026-08-01T04:00:00Z")),
                Fixtures.detection("d2", "R-0002", "high", Instant.parse("2026-08-01T03:00:00Z"))));

        String markdown = ReportMarkdown.render(report);

        assertTrue(markdown.contains("Total detections: **2**"), markdown);
        assertTrue(markdown.contains("critical: 1"), markdown);
        assertTrue(markdown.contains("high: 1"), markdown);
        assertTrue(markdown.contains("Sensors reporting: 48211"), markdown);
        assertTrue(markdown.contains("Sensors silent > 24h: 37"), markdown);
    }

    @Test
    void everyDetectionRendersItsTimelineTable() {
        String markdown = ReportMarkdown.render(Fixtures.report(List.of(
                Fixtures.detection("d1", "R-0002", "high", Instant.parse("2026-08-01T03:00:00Z")))));

        assertTrue(markdown.contains("### 1. R-0002 (high) — sensor sensor-1"), markdown);
        assertTrue(markdown.contains("| step | event_unique_id | ts |"), markdown);
        assertTrue(markdown.contains("| svchost | `evt-1` | 2026-08-01T02:11:04Z |"), markdown);
        assertTrue(markdown.contains("| child | `evt-2` | 2026-08-01T02:14:31Z |"), markdown);
        assertTrue(markdown.contains("Detection id: `d1`"), markdown);
    }

    @Test
    void aCompleteZeroDetectionReportSaysAllClearInWords() {
        String markdown = ReportMarkdown.render(Fixtures.report(List.of()));

        assertTrue(markdown.contains("No detections were raised"), markdown);
        assertTrue(markdown.contains("this is an all-clear, not a gap in coverage"), markdown);
        assertFalse(markdown.contains("not an all-clear"), markdown);
    }

    @Test
    void aPartialZeroDetectionReportRefusesToImplyAllClear() {
        CustomerReport report = ReportAssembler.assemble(
                Fixtures.CUSTOMER, Fixtures.REPORT_DATE, Fixtures.GENERATED_AT, Fixtures.lateRun(),
                new SensorHealth(Fixtures.CUSTOMER, 10, 3), List.of());

        String markdown = ReportMarkdown.render(report);

        assertTrue(markdown.contains("**Pipeline status:** PARTIAL"), markdown);
        assertTrue(markdown.contains("Absence of detections here is not an all-clear"), markdown);
        assertTrue(markdown.contains("no claim about activity on them"), markdown);
    }

    @Test
    void silentSensorsAreNamedAsABlindSpotOnlyWhenThereAreSome() {
        String clean = ReportMarkdown.render(ReportAssembler.assemble(
                Fixtures.CUSTOMER, Fixtures.REPORT_DATE, Fixtures.GENERATED_AT, Fixtures.completeRun(),
                new SensorHealth(Fixtures.CUSTOMER, 10, 0), List.of()));

        assertTrue(clean.contains("Sensors silent > 24h: 0"), clean);
        assertFalse(clean.contains("no claim about activity on them"), clean);
    }

    @Test
    void rendersWithoutTrailingWhitespaceSurprises() {
        String markdown = ReportMarkdown.render(Fixtures.report(List.of()));

        assertEquals(markdown.stripTrailing() + "\n", markdown);
    }
}
