package com.rmtronics.edr.report;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

/**
 * In-memory rows for the report tests. They stand in for the Spark reader's output, which
 * is exactly the point of {@link DetectionRow} being a plain record: the assembly rules a
 * customer would dispute are testable without a cluster, an object store or a database.
 */
final class Fixtures {

    static final LocalDate REPORT_DATE = LocalDate.parse("2026-08-01");
    static final Instant GENERATED_AT = Instant.parse("2026-08-02T04:31:55Z");
    static final Instant WATERMARK = Instant.parse("2026-08-02T00:14:00Z");
    static final String CUSTOMER = "cust-a";
    static final String RULESET = "2026-08-01T22:10Z@git:ab4f21c";
    static final String RUN_ID = "run-2026-08-01T22:00Z";

    static RunMetadata completeRun() {
        return new RunMetadata(RUN_ID, RULESET, 7788990011223344L, "SUCCESS", WATERMARK);
    }

    /** Watermark inside the day: 80 minutes of events had not landed when the run pinned. */
    static RunMetadata lateRun() {
        return new RunMetadata(RUN_ID, RULESET, 7788990011223344L, "SUCCESS",
                Instant.parse("2026-08-01T22:40:00Z"));
    }

    static DetectionRow detection(String detectionId, String ruleId, String severity, Instant detectedAt) {
        return detection(detectionId, ruleId, severity, detectedAt, CUSTOMER, false);
    }

    static DetectionRow detection(
            String detectionId, String ruleId, String severity, Instant detectedAt,
            String customerId, boolean shadow) {
        return new DetectionRow(
                detectionId,
                ruleId,
                3,
                severity,
                shadow,
                customerId,
                "sensor-1",
                "evt-anchor",
                List.of(
                        new DetectionRow.MatchedEvent("svchost", "evt-1",
                                Instant.parse("2026-08-01T02:11:04Z")),
                        new DetectionRow.MatchedEvent("child", "evt-2",
                                Instant.parse("2026-08-01T02:14:31Z"))),
                ruleId + " fired on sensor-1",
                RUN_ID,
                7788990011223344L,
                detectedAt);
    }

    static CustomerReport report(List<DetectionRow> detections) {
        return ReportAssembler.assemble(CUSTOMER, REPORT_DATE, GENERATED_AT, completeRun(),
                new SensorHealth(CUSTOMER, 48211, 37), detections);
    }

    private Fixtures() {
    }
}
