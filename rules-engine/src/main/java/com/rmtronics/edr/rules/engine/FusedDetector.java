package com.rmtronics.edr.rules.engine;

import com.rmtronics.edr.common.EventView;
import com.rmtronics.edr.rules.dsl.Rule;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Streams one sensor's time-ordered events through every rule's state machine in a
 * single pass — the fused pass of the daily run. One pass over the data regardless of
 * how many rules exist, which is why adding rules costs compute proportional to rule
 * count but never another scan of the corpus.
 *
 * <p>Matching is exhaustive: a partial match stays alive after being extended, so
 * excel spawning three powershells yields three candidate chains rather than one
 * arbitrary winner. That is bounded by {@code maxPartialsPerRule}, because a
 * pathological sensor must degrade one rule's completeness and never the run.
 *
 * <p>Thread-safety: {@link #detectForSensor} holds all mutable state locally — in a
 * private {@link Session} — so one instance is safely shared across Spark tasks. A
 * {@code Session} handed out by {@link #newSession()} is single-caller.
 */
public final class FusedDetector {

    public static final int DEFAULT_MAX_PARTIALS_PER_RULE = 10_000;

    private static final Pattern SUMMARY_REF = Pattern.compile("\\{(\\w+)\\.(\\w+)}");

    private final List<Rule> rules;
    private final int maxPartialsPerRule;

    public FusedDetector(List<Rule> rules) {
        this(rules, DEFAULT_MAX_PARTIALS_PER_RULE);
    }

    public FusedDetector(List<Rule> rules, int maxPartialsPerRule) {
        this.rules = List.copyOf(rules.stream().filter(r -> r.status() != Rule.RuleStatus.disabled).toList());
        this.maxPartialsPerRule = maxPartialsPerRule;
    }

    public List<Rule> rules() {
        return rules;
    }

    /**
     * @param events this sensor's events in ascending timestamp order — the run's single
     *               shuffle establishes that order, and expiry pruning depends on it
     */
    public Result detectForSensor(Iterable<EventView> events) {
        Session session = newSession();
        List<DetectionRecord> detections = new ArrayList<>();
        for (EventView event : events) {
            detections.addAll(session.advance(event));
        }
        return new Result(List.copyOf(detections), session.eventsExamined(), session.partialsDropped());
    }

    /**
     * The batch pass, held open: same machines, same transitions, fed one event at a time
     * by a caller that does not have the whole window in hand. {@link #detectForSensor} is
     * reimplemented on top of this, so the existing tests prove the two paths equivalent
     * rather than merely similar. One session per sensor; not thread-safe.
     */
    public Session newSession() {
        return new Session();
    }

    public final class Session {

        private final List<List<Partial>> live;
        private final Set<String> seen = new HashSet<>();
        private List<DetectionRecord> emitted = new ArrayList<>();
        private long examined;
        private long capped;

        private Session() {
            live = new ArrayList<>(rules.size());
            for (int i = 0; i < rules.size(); i++) {
                live.add(new ArrayList<>());
            }
        }

        /**
         * Feeds one event, in ascending timestamp order for this sensor.
         *
         * @return the detections this event completed. The returned list stays valid across
         *         further calls: a fresh buffer is allocated only after a non-empty return,
         *         so the hot no-detection path allocates nothing per event — this also runs
         *         under the batch pass, where per-event allocation is measurable.
         */
        public List<DetectionRecord> advance(EventView event) {
            if (!emitted.isEmpty()) {
                emitted = new ArrayList<>();
            }
            examined++;
            for (int i = 0; i < rules.size(); i++) {
                Rule rule = rules.get(i);
                List<Partial> partials = live.get(i);

                capped += FusedDetector.this.advance(rule, partials, event, seen, emitted);

                Rule.RuleStep first = rule.steps().get(0);
                if (first.event().name().equals(event.eventName()) && first.where().eval(event, Map.of())) {
                    if (rule.steps().size() == 1) {
                        FusedDetector.this.emit(rule, Map.of(first.id(), event), seen, emitted);
                    } else {
                        Map<String, EventView> bindings = new LinkedHashMap<>();
                        bindings.put(first.id(), event);
                        partials.add(new Partial(1, bindings));
                    }
                }
                capped += FusedDetector.this.enforceCap(partials);
            }
            return emitted;
        }

        /**
         * Drops every partial whose deadline has passed as of {@code asOf} — the same check
         * {@code advance} applies per event, available to callers whose sensor has gone
         * quiet and will never send the event that would trigger it. This is what bounds a
         * streaming caller's memory on an idle sensor.
         */
        public int expire(Instant asOf) {
            int dropped = 0;
            for (int i = 0; i < rules.size(); i++) {
                Rule rule = rules.get(i);
                Iterator<Partial> iterator = live.get(i).iterator();
                while (iterator.hasNext()) {
                    Partial partial = iterator.next();
                    Rule.RuleStep step = rule.steps().get(partial.nextIndex);
                    EventView reference = partial.bindings.get(step.withinOf());
                    if (asOf.isAfter(reference.timestamp().plus(step.within()))) {
                        iterator.remove();
                        dropped++;
                    }
                }
            }
            return dropped;
        }

        public int livePartials() {
            int total = 0;
            for (List<Partial> partials : live) {
                total += partials.size();
            }
            return total;
        }

        public long eventsExamined() {
            return examined;
        }

        public long partialsDropped() {
            return capped;
        }
    }

    /** Extends live partials with this event; returns how many were dropped by the cap. */
    private long advance(Rule rule, List<Partial> partials, EventView event,
                         Set<String> seen, List<DetectionRecord> detections) {
        if (partials.isEmpty()) {
            return 0;
        }
        List<Partial> extended = new ArrayList<>();
        Iterator<Partial> iterator = partials.iterator();
        while (iterator.hasNext()) {
            Partial partial = iterator.next();
            Rule.RuleStep step = rule.steps().get(partial.nextIndex);
            EventView reference = partial.bindings.get(step.withinOf());
            Instant deadline = reference.timestamp().plus(step.within());

            // events are time-ordered, so once past the deadline this partial can never
            // complete — dropping it here is what bounds memory to the live window
            if (event.timestamp().isAfter(deadline)) {
                iterator.remove();
                continue;
            }
            if (!step.event().name().equals(event.eventName())) {
                continue;
            }
            if (!step.where().eval(event, partial.bindings)) {
                continue;
            }
            Map<String, EventView> bindings = new LinkedHashMap<>(partial.bindings);
            bindings.put(step.id(), event);
            if (partial.nextIndex == rule.steps().size() - 1) {
                emit(rule, bindings, seen, detections);
            } else {
                extended.add(new Partial(partial.nextIndex + 1, bindings));
            }
        }
        partials.addAll(extended);
        return 0;
    }

    private long enforceCap(List<Partial> partials) {
        if (partials.size() <= maxPartialsPerRule) {
            return 0;
        }
        int excess = partials.size() - maxPartialsPerRule;
        // drop the oldest: they are nearest their deadline and least likely to complete
        partials.subList(0, excess).clear();
        return excess;
    }

    private void emit(Rule rule, Map<String, EventView> bindings,
                      Set<String> seen, List<DetectionRecord> detections) {
        EventView anchor = bindings.get(rule.anchorStepId());
        if (anchor == null) {
            return;
        }
        String identity = rule.ruleId() + "|" + anchor.sensorId() + "|" + anchor.eventUniqueId();
        if (!seen.add(identity)) {
            return;
        }
        List<DetectionRecord.MatchedEvent> matched = new ArrayList<>();
        for (Rule.RuleStep step : rule.steps()) {
            EventView bound = bindings.get(step.id());
            if (bound != null) {
                matched.add(new DetectionRecord.MatchedEvent(
                        step.id(), bound.eventUniqueId(), bound.timestamp()));
            }
        }
        detections.add(DetectionRecord.of(
                rule.ruleId(),
                rule.ruleVersion(),
                rule.severity().name(),
                !rule.reported(),
                anchor.customerId(),
                anchor.sensorId(),
                anchor.eventUniqueId(),
                matched,
                renderSummary(rule.emit().summary(), bindings)));
    }

    static String renderSummary(String template, Map<String, EventView> bindings) {
        Matcher matcher = SUMMARY_REF.matcher(template);
        StringBuilder out = new StringBuilder();
        while (matcher.find()) {
            EventView bound = bindings.get(matcher.group(1));
            Object value = bound == null ? null : bound.field(matcher.group(2));
            matcher.appendReplacement(out, Matcher.quoteReplacement(String.valueOf(value)));
        }
        matcher.appendTail(out);
        return out.toString();
    }

    /** A chain matched through {@code nextIndex - 1} and waiting for step {@code nextIndex}. */
    private record Partial(int nextIndex, Map<String, EventView> bindings) {
    }

    /**
     * @param eventsExamined events streamed through the machines, for throughput measurement
     * @param partialsDropped chains discarded by the cap — non-zero means a rule was
     *                        incomplete on some sensor and belongs in the run's metrics
     */
    public record Result(List<DetectionRecord> detections, long eventsExamined, long partialsDropped) {
    }

    /** Convenience for callers holding a plain map of sensor to events. */
    public static Map<String, Result> detectAll(FusedDetector detector, Map<String, List<EventView>> bySensor) {
        Map<String, Result> out = new HashMap<>();
        bySensor.forEach((sensorId, events) -> out.put(sensorId, detector.detectForSensor(events)));
        return out;
    }
}
