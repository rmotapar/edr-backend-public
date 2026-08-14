package com.rmtronics.edr.report;

import java.time.Instant;
import java.time.LocalDate;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * One customer's daily report, fully assembled and independent of both Spark and the
 * serialisation format — JSON and Markdown are two renderings of this one value, which is
 * why they can never disagree about a count.
 */
public record CustomerReport(
        String customerId,
        LocalDate reportDate,
        Instant generatedAt,
        /* null only when no watermark exists, which also forces PARTIAL */ Instant dataCompleteThrough,
        PipelineStatus pipelineStatus,
        /* null when COMPLETE */ String pipelineStatusReason,
        String rulesetVersion,
        Summary summary,
        List<DetectionRow> detections) {

    public CustomerReport {
        detections = detections == null ? List.of() : List.copyOf(detections);
    }

    /**
     * Counts first because that is what a human reads: the detection list is evidence,
     * the summary is the answer. {@code bySeverity} carries only the severities actually
     * present — a wall of zeroes buries the one that is not zero.
     */
    public record Summary(
            int totalDetections,
            Map<String, Integer> bySeverity,
            long sensorsReporting,
            long sensorsSilentGt24h) {

        public Summary {
            // LinkedHashMap, not Map.copyOf: the assembler orders severities by urgency and
            // Map.copyOf would randomise them, making two runs of the same data differ byte-wise.
            bySeverity = bySeverity == null
                    ? Map.of()
                    : Collections.unmodifiableMap(new LinkedHashMap<>(bySeverity));
        }
    }
}
