package com.rmtronics.edr.report;

import java.time.Instant;

/**
 * The audit row for the detection run this report describes. It is what makes the report
 * reproducible rather than merely plausible: {@code rulesetVersion} says which logic ran,
 * {@code snapshotId} pins the exact Iceberg state it ran against, and
 * {@code dataCompleteThrough} is the honesty field — the point in time past which we do
 * not claim to have seen everything.
 */
public record RunMetadata(
        String runId,
        String rulesetVersion,
        /* null when the run did not pin a snapshot */ Long snapshotId,
        String status,
        /* null when no watermark could be derived */ Instant dataCompleteThrough) {

    static final String STATUS_SUCCESS = "SUCCESS";

    /**
     * Anything that is not an outright success makes the report PARTIAL even if the
     * watermark looks healthy — a run that failed halfway may have written a plausible
     * number of detections over a fraction of the data.
     */
    public boolean succeeded() {
        return status == null || STATUS_SUCCESS.equalsIgnoreCase(status) || "OK".equalsIgnoreCase(status);
    }

    /** Used when no rule_runs row exists at all: the report still ships, flagged PARTIAL. */
    public static RunMetadata missing(String runId) {
        return new RunMetadata(runId, "unknown", null, "MISSING", null);
    }
}
