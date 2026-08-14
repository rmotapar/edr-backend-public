package com.rmtronics.edr.report;

import com.rmtronics.edr.common.Timestamps;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;

/**
 * The human rendering, written from the same {@link CustomerReport} value as the JSON so
 * the two can never disagree. Markdown rather than HTML because it is legible unrendered
 * — the form it will most often be read in is a terminal, an object-store preview or a
 * pasted chat message during an incident.
 *
 * <p>Deliberate ordering: completeness before findings. A reader who stops after the
 * header must still have learned whether this report covers the whole day.
 */
public final class ReportMarkdown {

    public static String render(CustomerReport report) {
        StringBuilder out = new StringBuilder();
        out.append("# EDR daily detection report — ").append(report.reportDate()).append("\n\n");
        out.append("- **Customer:** ").append(report.customerId()).append('\n');
        out.append("- **Generated:** ").append(Timestamps.format(report.generatedAt())).append('\n');
        out.append("- **Pipeline status:** ").append(report.pipelineStatus()).append('\n');
        if (report.pipelineStatusReason() != null) {
            out.append("  - ").append(report.pipelineStatusReason()).append('\n');
        }
        out.append("- **Data complete through:** ").append(instant(report.dataCompleteThrough())).append('\n');
        out.append("- **Ruleset version:** ").append(report.rulesetVersion()).append("\n\n");

        CustomerReport.Summary summary = report.summary();
        out.append("## Summary\n\n");
        out.append("- Total detections: **").append(summary.totalDetections()).append("**\n");
        for (Map.Entry<String, Integer> entry : summary.bySeverity().entrySet()) {
            out.append("  - ").append(entry.getKey()).append(": ").append(entry.getValue()).append('\n');
        }
        out.append("- Sensors reporting: ").append(summary.sensorsReporting()).append('\n');
        out.append("- Sensors silent > 24h: ").append(summary.sensorsSilentGt24h()).append('\n');
        if (summary.sensorsSilentGt24h() > 0) {
            // Named as a blind spot, not as a statistic: silent sensors are the part of the
            // fleet this report makes no claim about.
            out.append("  - These sensors sent no heartbeat in the last 24h; this report makes")
                    .append(" no claim about activity on them.\n");
        }
        out.append('\n');

        out.append("## Detections\n\n");
        if (report.detections().isEmpty()) {
            // The zero case is the one a customer is most likely to misread, so it says
            // out loud which of the two possible zeroes this is.
            out.append("No detections were raised for this customer on ").append(report.reportDate())
                    .append(".\n\n");
            out.append(report.pipelineStatus() == PipelineStatus.COMPLETE
                            ? "The detection pipeline ran to completion over the full day: this is"
                            + " an all-clear, not a gap in coverage.\n"
                            : "**The pipeline did not cover the full day — see the status above."
                            + " Absence of detections here is not an all-clear.**\n")
                    .append('\n');
            return finish(out);
        }

        int index = 0;
        for (DetectionRow row : report.detections()) {
            index++;
            out.append("### ").append(index).append(". ").append(row.ruleId())
                    .append(" (").append(Severities.normalise(row.severity())).append(") — sensor ")
                    .append(row.sensorId()).append("\n\n");
            out.append(row.summary() == null ? "" : row.summary() + "\n\n");
            out.append("- Detection id: `").append(row.detectionId()).append("`\n");
            out.append("- Rule version: ").append(row.ruleVersion()).append('\n');
            out.append("- Detected at: ").append(instant(row.detectedAt())).append('\n');
            out.append("- Anchor event: `").append(row.anchorEventId()).append("`\n");
            if (!row.matchedEvents().isEmpty()) {
                out.append("\n| step | event_unique_id | ts |\n|---|---|---|\n");
                for (DetectionRow.MatchedEvent event : row.matchedEvents()) {
                    out.append("| ").append(event.step())
                            .append(" | `").append(event.eventUniqueId())
                            .append("` | ").append(instant(event.timestamp())).append(" |\n");
                }
            }
            out.append('\n');
        }
        return finish(out);
    }

    /** Exactly one trailing newline: these objects get diffed between runs. */
    private static String finish(StringBuilder out) {
        return out.toString().stripTrailing() + "\n";
    }

    public static byte[] toBytes(CustomerReport report) {
        return render(report).getBytes(StandardCharsets.UTF_8);
    }

    private static String instant(Instant value) {
        return value == null ? "unknown" : Timestamps.format(value);
    }

    private ReportMarkdown() {
    }
}
