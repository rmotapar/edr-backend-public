package com.rmtronics.edr.report;

import com.rmtronics.edr.common.Timestamps;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Turns rows into a report. Pure by construction — no Spark, no S3, no clock of its own —
 * because every judgement a customer could dispute lives here: which detections are
 * visible, how they are counted and ordered, and whether we are willing to call the day
 * complete.
 */
public final class ReportAssembler {

    public static CustomerReport assemble(
            String customerId,
            LocalDate reportDate,
            Instant generatedAt,
            RunMetadata run,
            SensorHealth health,
            List<DetectionRow> detections) {

        StatusDecision decision = status(run, reportDate);

        List<DetectionRow> visible = new ArrayList<>();
        for (DetectionRow row : detections) {
            // Shadow rules execute and log but are never customer-reported — they are the
            // soak stage for new logic. The reader also filters shadow in SQL for partition
            // pruning; re-checking here means a future query edit cannot leak one into a
            // customer's inbox, which is a one-way mistake.
            if (row.shadow()) {
                continue;
            }
            if (customerId.equals(row.customerId())) {
                visible.add(row);
            }
        }
        visible.sort(DetectionRow.REPORT_ORDER);

        CustomerReport.Summary summary = new CustomerReport.Summary(
                visible.size(),
                countBySeverity(visible),
                health == null ? 0 : health.sensorsReporting(),
                health == null ? 0 : health.sensorsSilentGt24h());

        return new CustomerReport(
                customerId,
                reportDate,
                generatedAt,
                run.dataCompleteThrough(),
                decision.status(),
                decision.reason(),
                run.rulesetVersion(),
                summary,
                visible);
    }

    /**
     * The completeness verdict. Two independent things can make a day partial: the run
     * itself not succeeding, and the ingest watermark sitting inside the day — meaning
     * events for the tail of the day had not landed when the run pinned its snapshot.
     * A watermark past midnight is the positive evidence that the day closed.
     */
    public static StatusDecision status(RunMetadata run, LocalDate reportDate) {
        Instant windowEnd = reportDate.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant();

        if (!run.succeeded()) {
            return new StatusDecision(PipelineStatus.PARTIAL,
                    "detection run " + run.runId() + " finished with status " + run.status()
                            + "; detections may cover only part of the day");
        }
        if (run.dataCompleteThrough() == null) {
            return new StatusDecision(PipelineStatus.PARTIAL,
                    "no ingest watermark was recorded for run " + run.runId()
                            + "; completeness of the day cannot be asserted");
        }
        if (run.dataCompleteThrough().isBefore(windowEnd)) {
            Duration behind = Duration.between(run.dataCompleteThrough(), windowEnd);
            return new StatusDecision(PipelineStatus.PARTIAL,
                    "data is complete only through " + Timestamps.format(run.dataCompleteThrough())
                            + ", " + humanise(behind) + " before the end of the report window ("
                            + Timestamps.format(windowEnd)
                            + "); events arriving late for that period are not in this report"
                            + (run.snapshotId() == null ? "" : " (snapshot " + run.snapshotId() + ")"));
        }
        return new StatusDecision(PipelineStatus.COMPLETE, null);
    }

    /**
     * Ordered by urgency, not alphabetically, and zero-count severities omitted; a
     * TreeMap tail keeps any severity the rules module invents next deterministic.
     */
    static Map<String, Integer> countBySeverity(List<DetectionRow> detections) {
        Map<String, Integer> counts = new TreeMap<>();
        for (DetectionRow row : detections) {
            counts.merge(Severities.normalise(row.severity()), 1, Integer::sum);
        }
        Map<String, Integer> ordered = new LinkedHashMap<>();
        for (String severity : Severities.ORDER) {
            Integer count = counts.remove(severity);
            if (count != null) {
                ordered.put(severity, count);
            }
        }
        ordered.putAll(counts);
        return ordered;
    }

    private static String humanise(Duration duration) {
        long hours = duration.toHours();
        long minutes = duration.toMinutesPart();
        if (hours > 0) {
            return minutes == 0 ? hours + "h" : hours + "h" + minutes + "m";
        }
        return minutes > 0 ? minutes + "m" : duration.toSeconds() + "s";
    }

    /** Status plus the sentence that explains it; the reason is null exactly when COMPLETE. */
    public record StatusDecision(PipelineStatus status, String reason) {
    }

    private ReportAssembler() {
    }
}
