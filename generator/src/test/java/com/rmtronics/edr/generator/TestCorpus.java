package com.rmtronics.edr.generator;

import java.util.ArrayList;
import java.util.List;

/**
 * Builds a small corpus in memory. Every test drives the real {@link EventSource} with
 * the real CLI parser rather than calling the generators directly — a corpus assembled
 * by a test-only shortcut would prove nothing about what {@code GeneratorMain} produces.
 */
final class TestCorpus {

    /**
     * A 48-hour window: long enough for the near-miss whose powershell starts 25 hours
     * after its excel, which is the only planted chain that needs more than minutes.
     */
    private static final String[] BASE = {
            "--mode=backfill",
            "--event-time-start=2026-08-01T00:00:00Z",
            "--event-time-end=2026-08-03T00:00:00Z",
            "--customers=3",
            "--sensors=150",
            "--events-per-sensor-per-day=150",
            "--planted-r0001=3",
            "--planted-r0002=2",
            "--planted-r0003=2",
            "--near-misses=2",
            "--seed=42",
            "--dry-run"
    };

    record Corpus(GeneratorConfig config, Fleet fleet, PlantedSequences.Plan plan, List<GeneratedEvent> events) {
    }

    static Corpus generate(String... overrides) {
        List<String> args = new ArrayList<>(List.of(BASE));
        args.addAll(List.of(overrides));
        GeneratorConfig config = GeneratorConfig.parse(args.toArray(String[]::new));
        Fleet fleet = new Fleet(config);
        PlantedSequences.Plan plan = PlantedSequences.plan(
                config, fleet, config.eventTimeStart(), config.eventTimeEnd());
        EventSource source = EventSource.create(config, fleet, plan.sequences(),
                config.eventTimeStart(), config.eventTimeEnd(), 0, 1);
        List<GeneratedEvent> events = new ArrayList<>();
        GeneratedEvent event;
        while ((event = source.next()) != null) {
            events.add(event);
        }
        return new Corpus(config, fleet, plan, events);
    }

    static List<byte[]> serialize(Corpus corpus) {
        EventJson json = new EventJson(corpus.config().targetEventBytes());
        List<byte[]> out = new ArrayList<>(corpus.events().size());
        for (GeneratedEvent event : corpus.events()) {
            out.add(json.serialize(event));
        }
        return out;
    }

    private TestCorpus() {
    }
}
