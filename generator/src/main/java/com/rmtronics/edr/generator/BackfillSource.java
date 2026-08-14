package com.rmtronics.edr.generator;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;

/**
 * Historical corpus: event timestamps span the requested window, produced as fast as the
 * broker will take them. This is how a 72-hour corpus gets built in a couple of hours of
 * wall clock instead of 72.
 *
 * <p>It walks sensor by sensor rather than interleaving the fleet in time order. Nothing
 * downstream wants global time order — the message key is the sensor, so Kafka preserves
 * exactly the order that matters, and Iceberg partitions by event day regardless of
 * arrival order. Walking one sensor at a time in return keeps the working set to a single
 * {@link SensorSimulator} and makes the planted-sequence merge a two-pointer walk.
 */
final class BackfillSource implements EventSource {

    private final GeneratorConfig config;
    private final Fleet fleet;
    private final Map<Integer, PlantedSequences.PlantedSequence> carriers;
    private final Instant windowStart;
    private final long slotNanos;
    private final long eventsPerSensor;
    private final int shard;
    private final int shardCount;

    private int sensorIndex;
    private SensorSimulator simulator;
    private PlantedSequences.PlantedSequence sequence;
    private List<GeneratedEvent> plantedEvents = List.of();
    private int plantedCursor;
    private long benignEmitted;
    private Instant pendingBenign;

    BackfillSource(GeneratorConfig config, Fleet fleet, List<PlantedSequences.PlantedSequence> planted,
                   Instant windowStart, Instant windowEnd, int shard, int shardCount) {
        this.config = config;
        this.fleet = fleet;
        this.carriers = new PlantedSequences.Plan(planted, List.of()).byCarrier();
        this.windowStart = windowStart;
        this.eventsPerSensor = config.eventsPerSensorInWindow();
        this.slotNanos = Math.max(1, Duration.between(windowStart, windowEnd).toNanos() / eventsPerSensor);
        this.shard = shard;
        this.shardCount = shardCount;
        this.sensorIndex = shard - shardCount;
    }

    @Override
    public GeneratedEvent next() {
        while (true) {
            if (simulator == null && !advance()) {
                return null;
            }
            if (pendingBenign == null && benignEmitted < eventsPerSensor) {
                // one draw per slot, cached: recomputing it after a planted event won the
                // race would consume a second jitter draw and desynchronise the stream.
                // Milliseconds, not nanoseconds — no sensor timestamps finer than that, and
                // truncation is monotonic so the per-sensor ordering the detector needs holds.
                pendingBenign = windowStart.plusNanos((long) (slotNanos * (benignEmitted + simulator.jitter())))
                        .truncatedTo(ChronoUnit.MILLIS);
            }
            if (plantedCursor < plantedEvents.size()) {
                GeneratedEvent planted = plantedEvents.get(plantedCursor);
                if (pendingBenign == null || !planted.timestamp().isAfter(pendingBenign)) {
                    plantedCursor++;
                    if (plantedCursor == plantedEvents.size()) {
                        sequence.markEmitted();
                    }
                    return planted;
                }
            }
            if (pendingBenign == null) {
                simulator = null;
                continue;
            }
            Instant timestamp = pendingBenign;
            pendingBenign = null;
            benignEmitted++;
            return simulator.next(timestamp);
        }
    }

    private boolean advance() {
        sensorIndex += shardCount;
        if (sensorIndex >= fleet.sensors()) {
            return false;
        }
        sequence = carriers.get(sensorIndex);
        plantedEvents = sequence == null ? List.of() : sequence.events();
        plantedCursor = 0;
        benignEmitted = 0;
        pendingBenign = null;
        simulator = new SensorSimulator(fleet, config, sensorIndex, sequence != null);
        return true;
    }
}
