package com.rmtronics.edr.generator;

import com.rmtronics.edr.common.Timestamps;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;

/**
 * Entry point. Wires a {@link Fleet}, a set of {@link PlantedSequences}, one
 * {@link EventSource} per thread and one shared {@link EventSink}, then pumps.
 *
 * <p>The generator exists to make claims measurable. Two of them: how much this stack
 * ingests (steady mode, a fixed rate held for a fixed duration) and whether detection is
 * <em>correct</em> (backfill mode plus the ground-truth manifest). The second is the one
 * that is hard to buy any other way — real telemetry has no answer key.
 */
public final class GeneratorMain {

    /** Counters are flushed to the shared adders in blocks; per-event contention is not free at 500k/s. */
    private static final int FLUSH_EVERY = 512;

    /**
     * How far ahead planted sequences are scheduled when the run is unbounded.
     *
     * <p>Planting needs a window and an unbounded run has none. An hour is long enough that
     * the chains are not bunched into the first seconds and short enough that a demo sees
     * detections without waiting for a shift to end. After it elapses the run continues with
     * background traffic only — stated plainly because "the plants stopped" would otherwise
     * look like a fault.
     */
    private static final Duration PLANT_HORIZON = Duration.ofHours(1);

    /** How long a SIGTERM waits for the producer to drain before the JVM exits anyway. */
    private static final Duration SHUTDOWN_GRACE = Duration.ofSeconds(20);

    public static void main(String[] args) {
        if (GeneratorConfig.wantsHelp(args)) {
            System.out.print(GeneratorConfig.usage());
            return;
        }
        GeneratorConfig config;
        try {
            config = GeneratorConfig.parse(args);
        } catch (IllegalArgumentException e) {
            System.err.println("edr-generator: " + e.getMessage());
            System.err.println();
            System.err.print(GeneratorConfig.usage());
            System.exit(2);
            return;
        }
        try {
            run(config);
        } catch (IllegalArgumentException e) {
            System.err.println("edr-generator: " + e.getMessage());
            System.exit(2);
        } catch (IOException e) {
            System.err.println("edr-generator: cannot write the manifest: " + e.getMessage());
            System.exit(1);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.exit(130);
        }
    }

    private static void run(GeneratorConfig config) throws IOException, InterruptedException {
        Instant now = Instant.now();
        boolean backfill = config.mode() == GeneratorConfig.Mode.backfill;
        Instant windowStart = backfill ? config.eventTimeStart() : now;
        Instant windowEnd = backfill ? config.eventTimeEnd()
                : now.plus(config.unbounded() ? PLANT_HORIZON : config.duration());

        Fleet fleet = new Fleet(config);
        PlantedSequences.Plan plan = PlantedSequences.plan(config, fleet, windowStart, windowEnd);
        plan.notes().forEach(note -> System.out.println("[gen] note: " + note));
        announce(config, fleet, plan, windowStart, windowEnd);

        LongAdder events = new LongAdder();
        LongAdder bytes = new LongAdder();
        Progress progress = new Progress(events, bytes, config.progressInterval());
        long startNanos = System.nanoTime();

        // An unbounded run always ends by signal, so without this it would end by having its
        // JVM shot: no flush of the producer's in-flight batches, no summary, no manifest.
        // The hook sets the flag and then WAITS — a hook that only sets a flag races the
        // shutdown it was triggered by and loses.
        AtomicBoolean stopped = new AtomicBoolean();
        CountDownLatch drained = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("[gen] stopping — draining in-flight events");
            stopped.set(true);
            try {
                if (!drained.await(SHUTDOWN_GRACE.toSeconds(), TimeUnit.SECONDS)) {
                    System.out.println("[gen] drain did not finish within " + SHUTDOWN_GRACE);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "generator-shutdown"));

        try (EventSink sink = config.dryRun() ? EventSink.discarding() : new KafkaEventSink(config)) {
            progress.start();
            List<Thread> workers = new ArrayList<>(config.threads());
            // --max-events becomes a per-shard quota rather than a shared counter: reading a
            // shared total on every event would cost more than the events it is limiting
            long quota = config.maxEvents() <= 0 ? Long.MAX_VALUE
                    : Math.max(1, config.maxEvents() / config.threads());
            for (int shard = 0; shard < config.threads(); shard++) {
                EventSource source = EventSource.create(
                        config, fleet, plan.sequences(), windowStart, windowEnd, shard, config.threads());
                Thread worker = new Thread(
                        () -> pump(source, sink, new EventJson(config.targetEventBytes()),
                                events, bytes, quota, stopped::get),
                        "generator-" + shard);
                workers.add(worker);
                worker.start();
            }
            for (Thread worker : workers) {
                worker.join();
            }
            progress.stop();
            if (sink.failures() > 0) {
                System.out.printf("[gen] %,d sends FAILED — the reported throughput is not delivered throughput%n",
                        sink.failures());
                if (sink instanceof KafkaEventSink kafka) {
                    System.out.println("[gen] first error: " + kafka.firstError());
                }
            }
        }

        double elapsed = (System.nanoTime() - startNanos) / 1e9;
        System.out.printf("[gen] produced %,d events (%,.1f MiB) in %,.1fs — %,.0f events/s, %,.1f MiB/s%n",
                events.sum(), bytes.sum() / 1048576d, elapsed,
                events.sum() / elapsed, bytes.sum() / 1048576d / elapsed);

        List<GroundTruth.Detection> truth = GroundTruth.detections(plan.sequences());
        // both counts are of chains that fully shipped, which is what --max-events or the
        // end of a steady window can cut short
        long nearMisses = plan.sequences().stream()
                .filter(sequence -> !sequence.kind().truePositive() && sequence.emitted())
                .count();
        System.out.printf("[gen] ground truth: %,d planted detections, %,d near-misses%n",
                truth.size(), nearMisses);
        if (config.manifestOut() != null) {
            GroundTruth.write(config.manifestOut(), config, windowStart, windowEnd, plan.sequences());
            System.out.println("[gen] manifest written to " + config.manifestOut().toAbsolutePath());
        }
        // releases the shutdown hook. Reached on every path that gets here, signal or not —
        // a bounded run that never counted down would sit out the grace period on the way out.
        drained.countDown();
    }

    /**
     * @param stopped checked per event rather than per block: stopping is rare, the read is a
     *                plain volatile load, and a block's delay would be a visible pause at low rates
     */
    private static void pump(EventSource source, EventSink sink, EventJson json,
                             LongAdder events, LongAdder bytes, long quota, BooleanSupplier stopped) {
        long localEvents = 0;
        long localBytes = 0;
        long produced = 0;
        GeneratedEvent event;
        while (!stopped.getAsBoolean() && produced < quota && (event = source.next()) != null) {
            byte[] value = json.serialize(event);
            sink.send(event.sensorId(), value);
            produced++;
            localEvents++;
            localBytes += value.length;
            if (localEvents == FLUSH_EVERY) {
                events.add(localEvents);
                bytes.add(localBytes);
                localEvents = 0;
                localBytes = 0;
            }
        }
        events.add(localEvents);
        bytes.add(localBytes);
    }

    private static void announce(GeneratorConfig config, Fleet fleet, PlantedSequences.Plan plan,
                                 Instant windowStart, Instant windowEnd) {
        System.out.printf("[gen] mode=%s seed=%d threads=%d target=%s%n",
                config.mode(), config.seed(), config.threads(),
                config.dryRun() ? "dry-run" : config.bootstrapServers() + "/" + config.topic());
        System.out.printf("[gen] fleet: %,d sensors across %,d customers, %,d events/sensor/day%n",
                fleet.sensors(), fleet.customers(), config.eventsPerSensorPerDay());
        if (config.mode() == GeneratorConfig.Mode.backfill) {
            System.out.printf("[gen] event time %s .. %s (%s), %,d events/sensor, %,d events total%n",
                    Timestamps.format(windowStart), Timestamps.format(windowEnd),
                    Duration.between(windowStart, windowEnd),
                    config.eventsPerSensorInWindow(),
                    config.eventsPerSensorInWindow() * fleet.sensors());
        } else if (config.unbounded()) {
            System.out.printf("[gen] %,.0f events/s until stopped; plants scheduled across the first %s%n",
                    config.rate(), PLANT_HORIZON);
        } else {
            System.out.printf("[gen] %,.0f events/s for %s (%,.0f events)%n",
                    config.rate(), config.duration(), config.rate() * config.duration().toSeconds());
        }
        System.out.printf("[gen] planted %,d sequences on %,d carrier sensors%n",
                plan.sequences().size(), plan.sequences().size());
    }

    private GeneratorMain() {
    }
}
