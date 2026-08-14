package com.rmtronics.edr.report;

import java.time.Instant;
import java.util.Comparator;
import java.util.List;

/**
 * One row of {@code edr.detections} as plain Java. It exists so report assembly is a pure
 * function over records rather than over Spark Rows — the assembly rules (severity
 * counting, shadow suppression, ordering, JSON shape) are the part a customer sees, so
 * they get unit tests that run in milliseconds without a SparkSession.
 */
public record DetectionRow(
        String detectionId,
        String ruleId,
        int ruleVersion,
        String severity,
        boolean shadow,
        String customerId,
        String sensorId,
        String anchorEventId,
        List<MatchedEvent> matchedEvents,
        String summary,
        String runId,
        /* null when the run predates snapshot pinning */ Long snapshotId,
        Instant detectedAt) {

    public DetectionRow {
        matchedEvents = matchedEvents == null ? List.of() : List.copyOf(matchedEvents);
    }

    /**
     * Newest first within a severity, severities most-urgent first: an analyst reads the
     * top of the report under time pressure, so the ordering has to be an editorial
     * decision rather than whatever order the scan happened to emit.
     */
    public static final Comparator<DetectionRow> REPORT_ORDER =
            Comparator.<DetectionRow>comparingInt(d -> Severities.rank(d.severity()))
                    .thenComparing(DetectionRow::detectedAt,
                            Comparator.nullsLast(Comparator.reverseOrder()))
                    .thenComparing(DetectionRow::detectionId,
                            Comparator.nullsLast(Comparator.naturalOrder()));

    /** Full identifiers plus the timestamp, so every step drills back to a stored row. */
    public record MatchedEvent(String step, String eventUniqueId, Instant timestamp) {
    }
}
