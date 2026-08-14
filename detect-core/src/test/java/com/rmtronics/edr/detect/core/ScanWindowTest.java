package com.rmtronics.edr.detect.core;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The window is the difference between a correct report and one that quietly loses every
 * attack chain that crosses midnight, so its two boundaries are pinned here.
 */
class ScanWindowTest {

    private static final LocalDate REPORT_DATE = LocalDate.of(2026, 8, 5);

    @Test
    void startsFortyEightHoursBeforeTheReportDay() {
        ScanWindow window = ScanWindow.forReportDate(REPORT_DATE);

        assertEquals(Instant.parse("2026-08-03T00:00:00Z"), window.startInclusive());
        assertEquals(Instant.parse("2026-08-06T00:00:00Z"), window.endExclusive());
        assertEquals(72, window.duration().toHours());
    }

    @Test
    void consecutiveRunsOverlapByExactlyTheLookback() {
        // the overlap is intentional — it is how a chain that spans midnight gets seen whole
        // — and it is exactly what the anti-join has to clean up afterwards
        ScanWindow today = ScanWindow.forReportDate(REPORT_DATE);
        ScanWindow tomorrow = ScanWindow.forReportDate(REPORT_DATE.plusDays(1));

        assertEquals(48, Duration.between(tomorrow.startInclusive(), today.endExclusive()).toHours());
    }

    @Test
    void lookbackIsTwoMaximumHops() {
        // 3 steps = 2 hops, each capped at 24h by the DSL — the window is derived, not chosen
        assertEquals(48, ScanWindow.LOOKBACK.toHours());
    }

    @Test
    void crossesMonthAndYearBoundaries() {
        ScanWindow window = ScanWindow.forReportDate(LocalDate.of(2026, 1, 1));

        assertEquals(Instant.parse("2025-12-30T00:00:00Z"), window.startInclusive());
        assertEquals(Instant.parse("2026-01-02T00:00:00Z"), window.endExclusive());
    }

    @Test
    void antiJoinLooksBackAsFarAsTheWindowsOverlap() {
        assertEquals(LocalDate.of(2026, 8, 3),
                ScanWindow.forReportDate(REPORT_DATE).earliestOverlappingReportDate());
    }

    @Test
    void anExplicitWindowEndsWhereItIsTold() {
        ScanWindow window = ScanWindow.endingAt(
                Instant.parse("2026-08-10T18:00:00Z"), Duration.ofHours(2));

        assertEquals(Instant.parse("2026-08-10T16:00:00Z"), window.startInclusive());
        assertEquals(Instant.parse("2026-08-10T18:00:00Z"), window.endExclusive());
        assertEquals(LocalDate.of(2026, 8, 10), window.reportDate());
    }

    @Test
    void anExplicitWindowFilesUnderTheDayItReadNotTheOneItStoppedAt() {
        // ending exactly at midnight, the last instant read belongs to the previous day —
        // filing under the day after would name a partition the run never opened
        ScanWindow window = ScanWindow.endingAt(
                Instant.parse("2026-08-11T00:00:00Z"), Duration.ofHours(2));

        assertEquals(LocalDate.of(2026, 8, 10), window.reportDate());
        assertEquals(Instant.parse("2026-08-10T22:00:00Z"), window.startInclusive());
    }

    @Test
    void anExplicitWindowStillAntiJoinsAcrossTheFullOverlap() {
        // the lookback the anti-join uses is a property of the DAILY windows that may have
        // reported the same chain, not of this run's window — narrowing it here would let a
        // short run re-write a detection a neighbouring daily run already filed
        assertEquals(LocalDate.of(2026, 8, 8),
                ScanWindow.endingAt(Instant.parse("2026-08-10T18:00:00Z"), Duration.ofHours(2))
                        .earliestOverlappingReportDate());
    }

    @Test
    void rejectsANonPositiveLookback() {
        assertThrows(IllegalArgumentException.class,
                () -> ScanWindow.endingAt(Instant.parse("2026-08-10T18:00:00Z"), Duration.ZERO));
    }
}
