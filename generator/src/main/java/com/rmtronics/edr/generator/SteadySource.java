package com.rmtronics.edr.generator;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.locks.LockSupport;

/**
 * Real-time load: event timestamps are wall-clock now, produced at a fixed
 * events/second for a fixed duration. This is the mode that produces quotable numbers —
 * sustained ingest rate, consumer lag, end-to-end latency — because the arrival pattern
 * is the one the deployed system would actually see.
 *
 * <p>Sensors are visited at random rather than round-robin. A round-robin fleet emits a
 * perfectly uniform key distribution, which flatters partition balance; random selection
 * gives the natural imbalance a real fleet has and keeps the measurement honest.
 */
final class SteadySource implements EventSource {

    private static final long ROLE_PICK = 0x6666_6666L;

    /** Below this, parking costs more than it saves; the absolute deadline absorbs the slip. */
    private static final long PARK_THRESHOLD_NANOS = 200_000;

    private final GeneratorConfig config;
    private final Fleet fleet;
    private final Map<Integer, PlantedSequences.PlantedSequence> carriers;
    private final SensorSimulator[] simulators;
    private final Deque<Injection> injections;
    private final Random picker;
    private final int shard;
    private final int shardCount;
    private final double nanosPerEvent;
    private final long runNanos;

    private long startNanos;
    private long emitted;

    SteadySource(GeneratorConfig config, Fleet fleet, List<PlantedSequences.PlantedSequence> planted,
                 Instant windowStart, Instant windowEnd, int shard, int shardCount) {
        this.config = config;
        this.fleet = fleet;
        this.carriers = new PlantedSequences.Plan(planted, List.of()).byCarrier();
        this.shard = shard;
        this.shardCount = shardCount;
        this.simulators = new SensorSimulator[shardSensors(fleet.sensors(), shard, shardCount)];
        this.picker = new Random(Uuids.derive(config.seed(), ROLE_PICK, shard));
        // each shard carries its share of the target rate, so --rate stays fleet-wide
        this.nanosPerEvent = 1_000_000_000d / (config.rate() / shardCount);
        // an unbounded run stops when the pump is told to stop, never on its own clock;
        // windowEnd still bounds where planted sequences are scheduled, which is why this
        // cannot simply read the window
        this.runNanos = config.unbounded()
                ? Long.MAX_VALUE
                : java.time.Duration.between(windowStart, windowEnd).toNanos();
        this.injections = schedule(planted);
        this.startNanos = Long.MIN_VALUE;
    }

    private Deque<Injection> schedule(List<PlantedSequences.PlantedSequence> planted) {
        List<Injection> scheduled = new ArrayList<>();
        for (PlantedSequences.PlantedSequence sequence : planted) {
            if (sequence.sensorIndex() % shardCount != shard) {
                continue;
            }
            List<GeneratedEvent> events = sequence.events();
            for (int i = 0; i < events.size(); i++) {
                scheduled.add(new Injection(events.get(i), sequence, i == events.size() - 1));
            }
        }
        scheduled.sort(Comparator.comparing(injection -> injection.event().timestamp()));
        return new ArrayDeque<>(scheduled);
    }

    @Override
    public GeneratedEvent next() {
        if (startNanos == Long.MIN_VALUE) {
            startNanos = System.nanoTime();
        }
        long now = System.nanoTime();
        if (now - startNanos >= runNanos) {
            return null;
        }
        // pace against an absolute deadline rather than sleeping a fixed slice per event:
        // a per-event sleep accumulates its own overhead and the run drifts slow
        long due = startNanos + (long) (emitted * nanosPerEvent);
        if (due - now > PARK_THRESHOLD_NANOS) {
            LockSupport.parkNanos(due - now);
        }
        emitted++;

        Instant timestamp = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
        Injection head = injections.peek();
        if (head != null && !head.event().timestamp().isAfter(timestamp)) {
            injections.poll();
            if (head.last()) {
                head.sequence().markEmitted();
            }
            return head.event();
        }
        return simulator(picker.nextInt(simulators.length)).next(timestamp);
    }

    private SensorSimulator simulator(int slot) {
        SensorSimulator cached = simulators[slot];
        if (cached == null) {
            int sensorIndex = shard + slot * shardCount;
            cached = new SensorSimulator(fleet, config, sensorIndex, carriers.containsKey(sensorIndex));
            simulators[slot] = cached;
        }
        return cached;
    }

    private static int shardSensors(int sensors, int shard, int shardCount) {
        return Math.max(1, (sensors - shard + shardCount - 1) / shardCount);
    }

    /** @param last marks the event whose delivery completes the chain, and only then is it ground truth */
    private record Injection(GeneratedEvent event, PlantedSequences.PlantedSequence sequence, boolean last) {
    }
}
