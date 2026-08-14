package com.rmtronics.edr.generator;

import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The CLI is the tool's whole interface, and a silently ignored flag is worse than a
 * rejected one — it produces a run that looks like the one you asked for and is not.
 * Unknown options therefore fail the process rather than being skipped.
 */
class GeneratorConfigTest {

    @Test
    void defaultsDescribeTheHalfPercentModel() {
        GeneratorConfig config = GeneratorConfig.parse(new String[0]);

        assertEquals(GeneratorConfig.Mode.steady, config.mode());
        assertEquals(5, config.customers());
        assertEquals(250_000, config.sensors());
        assertEquals(2_000, config.eventsPerSensorPerDay());
        assertEquals(5787d, config.rate());
        assertEquals("edr-events", config.topic());
        assertEquals("talos-demos-kafka-bootstrap.primary.svc.cluster.local:9092", config.bootstrapServers());
        assertEquals(new GeneratorConfig.Mix(20, 50, 25, 5), config.mix());
        assertEquals(0, config.targetEventBytes());
    }

    @Test
    void everyDocumentedFlagParses() {
        GeneratorConfig config = GeneratorConfig.parse(new String[]{
                "--mode=backfill",
                "--bootstrap-servers=192.0.2.10:9094",
                "--topic=edr-raw",
                "--acks=all",
                "--compression=zstd",
                "--linger-ms=50",
                "--batch-size=1048576",
                "--event-time-start=2026-08-01T00:00:00Z",
                "--event-time-end=2026-08-04T00:00:00Z",
                "--rate=20000",
                "--duration=PT30M",
                "--customers=7",
                "--sensors=1000",
                "--events-per-sensor-per-day=500",
                "--mix=process=30,file=40,network=25,sensor=5",
                "--planted-r0001=11",
                "--planted-r0002=12",
                "--planted-r0003=13",
                "--near-misses=4",
                "--manifest-out=/tmp/manifest.json",
                "--target-event-bytes=10240",
                "--seed=99",
                "--threads=4",
                "--progress-interval=PT2S",
                "--dry-run",
                "--max-events=1000000"});

        assertEquals(GeneratorConfig.Mode.backfill, config.mode());
        assertEquals("192.0.2.10:9094", config.bootstrapServers());
        assertEquals("edr-raw", config.topic());
        assertEquals("all", config.acks());
        assertEquals("zstd", config.compression());
        assertEquals(50, config.lingerMs());
        assertEquals(1_048_576, config.batchSize());
        assertEquals(Instant.parse("2026-08-01T00:00:00Z"), config.eventTimeStart());
        assertEquals(Instant.parse("2026-08-04T00:00:00Z"), config.eventTimeEnd());
        assertEquals(20_000d, config.rate());
        assertEquals(Duration.ofMinutes(30), config.duration());
        assertEquals(7, config.customers());
        assertEquals(1_000, config.sensors());
        assertEquals(500, config.eventsPerSensorPerDay());
        assertEquals(new GeneratorConfig.Mix(30, 40, 25, 5), config.mix());
        assertEquals(11, config.plantedR0001());
        assertEquals(12, config.plantedR0002());
        assertEquals(13, config.plantedR0003());
        assertEquals(4, config.nearMisses());
        assertEquals(Path.of("/tmp/manifest.json"), config.manifestOut());
        assertEquals(10_240, config.targetEventBytes());
        assertEquals(99L, config.seed());
        assertEquals(4, config.threads());
        assertEquals(Duration.ofSeconds(2), config.progressInterval());
        assertTrue(config.dryRun());
        assertEquals(1_000_000L, config.maxEvents());
        assertEquals(1_500L, config.eventsPerSensorInWindow());
    }

    @Test
    void unknownOptionsFailFast() {
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> GeneratorConfig.parse(new String[]{"--sensor=100"}));
        assertTrue(failure.getMessage().contains("sensor"));
    }

    @Test
    void anImpossibleWindowIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> GeneratorConfig.parse(new String[]{
                "--event-time-start=2026-08-04T00:00:00Z", "--event-time-end=2026-08-01T00:00:00Z"}));
    }

    @Test
    void moreCarrierSensorsThanSensorsIsRejected() {
        // one planted sequence per sensor is a correctness invariant, not a preference:
        // two chains on one sensor can complete each other
        GeneratorConfig config = GeneratorConfig.parse(new String[]{
                "--sensors=4", "--customers=2", "--planted-r0001=10", "--near-misses=0"});
        Fleet fleet = new Fleet(config);
        assertThrows(IllegalArgumentException.class, () -> PlantedSequences.plan(
                config, fleet, Instant.parse("2026-08-01T00:00:00Z"), Instant.parse("2026-08-03T00:00:00Z")));
    }

    @Test
    void usageListsEveryFlagTheParserAccepts() {
        String usage = GeneratorConfig.usage();
        for (String flag : new String[]{"--mode", "--seed", "--bootstrap-servers", "--topic", "--acks",
                "--compression", "--linger-ms", "--batch-size", "--dry-run", "--event-time-start",
                "--event-time-end", "--rate", "--duration", "--customers", "--sensors",
                "--events-per-sensor-per-day", "--mix", "--planted-r0001", "--planted-r0002",
                "--planted-r0003", "--near-misses", "--manifest-out", "--target-event-bytes",
                "--threads", "--max-events", "--progress-interval"}) {
            assertTrue(usage.contains(flag), "usage does not document " + flag);
        }
    }

    // ---- unbounded steady runs ----

    /**
     * PT0S means "until stopped". It used to be rejected outright, which is why the loadgen
     * Deployment ran a 10-minute default and looked like a restart cycle rather than load.
     */
    @Test
    void aZeroDurationIsUnbounded() {
        GeneratorConfig config = GeneratorConfig.parse(new String[]{"--duration=PT0S"});

        assertTrue(config.unbounded());
        assertEquals(Duration.ZERO, config.duration());
    }

    @Test
    void anOrdinaryDurationIsNotUnbounded() {
        assertFalse(GeneratorConfig.parse(new String[]{"--duration=PT10M"}).unbounded());
        assertFalse(GeneratorConfig.parse(new String[]{}).unbounded());
    }

    /** Zero is meaningful; negative is still a typo. */
    @Test
    void aNegativeDurationIsStillRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> GeneratorConfig.parse(new String[]{"--duration=PT-5M"}));
    }
}
