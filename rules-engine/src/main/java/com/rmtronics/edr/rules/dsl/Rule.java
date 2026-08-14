package com.rmtronics.edr.rules.dsl;

import com.rmtronics.edr.common.EventName;

import java.time.Duration;
import java.util.List;

/**
 * A compiled rule: data, never engine code. The same compiled form drives the batch
 * fused pass today and would drive a Flink broadcast-state operator unchanged — the
 * rule author never learns which executed it.
 */
public record Rule(
        String ruleId,
        int ruleVersion,
        int dslVersion,
        String name,
        String title,
        Severity severity,
        RuleStatus status,
        List<RuleStep> steps,
        Emit emit,
        String anchorStepId,
        List<String> references) {

    /** Longest gap any single hop may span; the 72h scan window is derived from this. */
    public static final Duration MAX_WITHIN = Duration.ofHours(24);

    public RuleStep step(String id) {
        for (RuleStep step : steps) {
            if (step.id().equals(id)) {
                return step;
            }
        }
        return null;
    }

    public boolean reported() {
        return status == RuleStatus.live;
    }

    /** One step per event examined, so a rule referencing 3 event types prunes to 3 classes. */
    public record RuleStep(
            String id,
            EventName event,
            Expr where,
            /* null on the first step */ Duration within,
            /* null on the first step */ String withinOf) {
    }

    public record Emit(String summary, List<String> fields) {
    }

    public enum Severity {
        low, medium, high, critical
    }

    /** shadow rules execute and log but are never customer-reported — the soak stage. */
    public enum RuleStatus {
        shadow, live, disabled
    }
}
