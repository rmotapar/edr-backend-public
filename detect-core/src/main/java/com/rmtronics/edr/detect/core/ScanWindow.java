package com.rmtronics.edr.detect.core;

import com.rmtronics.edr.rules.dsl.Rule;

import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;

/**
 * The slice of {@code edr.events} one daily run reads.
 *
 * <p>The lookback is not a guess, it is arithmetic on the DSL's own cap: a rule has at
 * most three steps, so at most two hops, and {@link Rule#MAX_WITHIN} caps each hop at
 * 24h. A chain that <em>completes</em> anywhere inside the report day therefore cannot
 * have started earlier than 48h before the day began. Reading further back would cost
 * partitions and find nothing; reading less would silently drop cross-midnight chains,
 * which is the failure mode nobody notices.
 *
 * <p>The consequence is that consecutive runs overlap by 48h and legitimately re-derive
 * detections a neighbouring run already wrote. That is by design — {@code detection_id}
 * is deterministic and the anti-join before the write removes them — and it is also what
 * lets a chain that starts today and finishes in two days still be reported, by the run
 * for the day it completes on.
 *
 * @param reportDate     the day being reported; detections and the audit row file under it
 * @param startInclusive first instant read
 * @param endExclusive   first instant <em>not</em> read — midnight after the report day for
 *                       a daily run, an arbitrary instant for {@link #endingAt}
 */
public record ScanWindow(LocalDate reportDate, Instant startInclusive, Instant endExclusive)
        implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Two hops of the maximum window: 48h. */
    public static final Duration LOOKBACK = Rule.MAX_WITHIN.multipliedBy(2);

    public static ScanWindow forReportDate(LocalDate reportDate) {
        Instant dayStart = reportDate.atStartOfDay(ZoneOffset.UTC).toInstant();
        return new ScanWindow(
                reportDate,
                dayStart.minus(LOOKBACK),
                reportDate.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant());
    }

    /**
     * An arbitrary window ending at a chosen instant — the on-demand, "what just landed"
     * shape, where scanning three day-partitions to answer a question about the last two
     * hours is most of the run's cost and none of its value.
     *
     * <p><b>What this gives up, stated rather than hidden.</b> {@link #LOOKBACK} is not a
     * tuning parameter, it is arithmetic on the DSL's own cap, and it exists so that a
     * chain which <em>completes</em> inside the reported period is seen whole even though
     * it started before it. A window shorter than 48h therefore finds chains that lie
     * wholly inside it and can cut one that began earlier — the same failure the daily
     * window is shaped to avoid. That is the right trade for a run whose corpus was
     * produced seconds ago, and the wrong one for a scheduled report, which is why the
     * nightly cannot reach this factory.
     *
     * <p>The report date is the date of the window's last instant rather than of
     * {@code endExclusive}, so a window ending exactly at midnight files under the day it
     * actually read instead of the one it stopped at.
     *
     * @param endExclusive first instant <em>not</em> read; the window is [end-lookback, end)
     * @param lookback     how far back to read from there
     */
    public static ScanWindow endingAt(Instant endExclusive, Duration lookback) {
        if (lookback.isZero() || lookback.isNegative()) {
            throw new IllegalArgumentException("lookback must be positive, got " + lookback);
        }
        LocalDate reportDate = endExclusive.minusNanos(1).atZone(ZoneOffset.UTC).toLocalDate();
        return new ScanWindow(reportDate, endExclusive.minus(lookback), endExclusive);
    }

    public Duration duration() {
        return Duration.between(startInclusive, endExclusive);
    }

    /**
     * Earliest report_date whose detections can collide with this run's. A detection is
     * filed under the report date of the run that produced it, so the anti-join has to
     * look back exactly as far as the windows overlap — and forward without bound, because
     * a backfill may re-run an old date after newer ones have already been reported.
     */
    public LocalDate earliestOverlappingReportDate() {
        return reportDate.minusDays(LOOKBACK.toDays());
    }
}
