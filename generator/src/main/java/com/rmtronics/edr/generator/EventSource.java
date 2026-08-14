package com.rmtronics.edr.generator;

import java.time.Instant;
import java.util.List;

/**
 * A shard's stream of events, deliberately independent of Kafka. Generation and delivery
 * are separate so the verification test can run the real corpus through the real rules
 * engine with no broker in the room — a test that needs infrastructure to run is a test
 * that stops being run.
 */
interface EventSource {

    /** The next event, or null when this shard is exhausted. */
    GeneratedEvent next();

    /**
     * @param shard      this worker's index; a shard owns the sensors where
     *                   {@code index % shardCount == shard}, so per-sensor content never
     *                   depends on how many threads are running
     */
    static EventSource create(GeneratorConfig config, Fleet fleet,
                              List<PlantedSequences.PlantedSequence> planted,
                              Instant windowStart, Instant windowEnd, int shard, int shardCount) {
        return config.mode() == GeneratorConfig.Mode.backfill
                ? new BackfillSource(config, fleet, planted, windowStart, windowEnd, shard, shardCount)
                : new SteadySource(config, fleet, planted, windowStart, windowEnd, shard, shardCount);
    }
}
