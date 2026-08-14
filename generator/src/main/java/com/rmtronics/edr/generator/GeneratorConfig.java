package com.rmtronics.edr.generator;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The whole command-line surface, parsed once and then immutable. Every knob that
 * changes what lands in Kafka is here rather than in a properties file, because the
 * measurements this generator exists to produce are only quotable if the exact
 * invocation that produced them is quotable too.
 *
 * <p>Defaults describe the 0.5%-scale prototype of the design: 5 customers, 250,000
 * sensors, 2,000 events/sensor/day — 500M events/day, whose 5,787 events/second average
 * is the {@code --rate} default.
 */
record GeneratorConfig(
        Mode mode,
        String bootstrapServers,
        String topic,
        String acks,
        String compression,
        int lingerMs,
        int batchSize,
        Instant eventTimeStart,
        Instant eventTimeEnd,
        double rate,
        Duration duration,
        int customers,
        int sensors,
        int eventsPerSensorPerDay,
        Mix mix,
        int plantedR0001,
        int plantedR0002,
        int plantedR0003,
        int nearMisses,
        Path manifestOut,
        int targetEventBytes,
        long seed,
        int threads,
        Duration progressInterval,
        boolean dryRun,
        long maxEvents) {

    enum Mode {
        /** Event timestamps span a chosen historical window, produced as fast as the broker takes them. */
        backfill,
        /** Event timestamps are wall-clock now, produced at a fixed events/second. */
        steady
    }

    /** Relative weights, not percentages — they are normalised, so any scale works. */
    record Mix(int process, int file, int network, int sensor) {

        int total() {
            return process + file + network + sensor;
        }
    }

    GeneratorConfig {
        require(customers > 0, "--customers must be positive");
        require(sensors > 0, "--sensors must be positive");
        require(sensors >= customers, "--sensors must be at least --customers");
        require(eventsPerSensorPerDay > 0, "--events-per-sensor-per-day must be positive");
        require(mix.total() > 0, "--mix weights must not all be zero");
        require(threads >= 1, "--threads must be at least 1");
        require(rate > 0, "--rate must be positive");
        // zero is legal and means "until stopped" — see unbounded()
        require(!duration.isNegative(), "--duration must not be negative");
        require(eventTimeStart.isBefore(eventTimeEnd), "--event-time-start must be before --event-time-end");
        require(targetEventBytes == 0 || targetEventBytes >= 512,
                "--target-event-bytes must be 0 (off) or at least 512");
        require(plantedR0001 >= 0 && plantedR0002 >= 0 && plantedR0003 >= 0 && nearMisses >= 0,
                "planted counts cannot be negative");
    }

    /**
     * True when the steady run has no end: {@code --duration=PT0S} means "until stopped".
     *
     * <p>Zero rather than a sentinel like -1 because a duration of zero already means "no
     * time at all", and a run of no time is the one thing nobody wants — so the value is
     * free to mean the opposite without ambiguity.
     */
    boolean unbounded() {
        return duration.isZero();
    }

    /** Events one sensor emits across the backfill window, at the configured daily rate. */
    long eventsPerSensorInWindow() {
        double days = (double) Duration.between(eventTimeStart, eventTimeEnd).toMillis() / 86_400_000d;
        return Math.max(1, Math.round(days * eventsPerSensorPerDay));
    }

    static GeneratorConfig parse(String[] args) {
        Map<String, String> opts = new LinkedHashMap<>();
        for (String arg : args) {
            if (!arg.startsWith("--")) {
                throw new IllegalArgumentException("unexpected argument '" + arg + "' — options look like --key=value");
            }
            int eq = arg.indexOf('=');
            String key = eq < 0 ? arg.substring(2) : arg.substring(2, eq);
            opts.put(key, eq < 0 ? "true" : arg.substring(eq + 1));
        }

        // The backfill window defaults to the design's 72h detection scan window ending on
        // the hour. It is wall-clock derived, so pin it explicitly whenever the run has to
        // be byte-reproducible — --seed alone does not freeze it.
        Instant defaultEnd = Instant.now().truncatedTo(ChronoUnit.HOURS);

        GeneratorConfig config = new GeneratorConfig(
                enumOpt(opts, "mode", Mode.class, Mode.steady),
                stringOpt(opts, "bootstrap-servers", "talos-demos-kafka-bootstrap.primary.svc.cluster.local:9092"),
                stringOpt(opts, "topic", "edr-events"),
                stringOpt(opts, "acks", "1"),
                stringOpt(opts, "compression", "lz4"),
                intOpt(opts, "linger-ms", 20),
                intOpt(opts, "batch-size", 256 * 1024),
                instantOpt(opts, "event-time-start", defaultEnd.minus(72, ChronoUnit.HOURS)),
                instantOpt(opts, "event-time-end", defaultEnd),
                doubleOpt(opts, "rate", 5787d),
                durationOpt(opts, "duration", Duration.ofMinutes(10)),
                intOpt(opts, "customers", 5),
                intOpt(opts, "sensors", 250_000),
                intOpt(opts, "events-per-sensor-per-day", 2_000),
                mixOpt(opts),
                intOpt(opts, "planted-r0001", 20),
                intOpt(opts, "planted-r0002", 8),
                intOpt(opts, "planted-r0003", 3),
                intOpt(opts, "near-misses", 5),
                pathOpt(opts, "manifest-out"),
                intOpt(opts, "target-event-bytes", 0),
                longOpt(opts, "seed", 1L),
                intOpt(opts, "threads", 1),
                durationOpt(opts, "progress-interval", Duration.ofSeconds(10)),
                boolOpt(opts, "dry-run", false),
                longOpt(opts, "max-events", 0L));

        opts.remove("help");
        if (!opts.isEmpty()) {
            throw new IllegalArgumentException("unknown option(s): " + String.join(", ", opts.keySet()));
        }
        return config;
    }

    static boolean wantsHelp(String[] args) {
        for (String arg : args) {
            if (arg.equals("--help") || arg.equals("-h")) {
                return true;
            }
        }
        return false;
    }

    static String usage() {
        return """
                edr-generator — synthetic EDR event source for the prototype lakehouse

                  --mode=backfill|steady           steady
                  --seed=<long>                    1        deterministic corpus for a given seed

                kafka
                  --bootstrap-servers=<host:port>  talos-demos-kafka-bootstrap.primary.svc.cluster.local:9092
                  --topic=<name>                   edr-events
                  --acks=0|1|all                   1
                  --compression=none|lz4|zstd|...  lz4
                  --linger-ms=<int>                20
                  --batch-size=<bytes>             262144
                  --dry-run                        serialise but do not connect to a broker

                backfill mode
                  --event-time-start=<instant>     now-72h (hour-truncated)
                  --event-time-end=<instant>       now (hour-truncated)

                steady mode
                  --rate=<events/sec>              5787     the 0.5% model's average
                  --duration=<ISO-8601>            PT10M    PT0S runs until stopped

                fleet
                  --customers=<int>                5
                  --sensors=<int>                  250000
                  --events-per-sensor-per-day=<n>  2000
                  --mix=process=20,file=50,network=25,sensor=5

                ground truth
                  --planted-r0001=<int>            20
                  --planted-r0002=<int>            8
                  --planted-r0003=<int>            3
                  --near-misses=<int>              5        per near-miss family (7 families)
                  --manifest-out=<path>            (none)   JSON list of planted detections

                shape and throughput
                  --target-event-bytes=<int>       0        0 = off (~400 byte events)
                  --threads=<int>                  1        shards by sensor; content unchanged
                  --max-events=<long>              0        0 = unlimited
                  --progress-interval=<ISO-8601>   PT10S
                """;
    }

    // ---- typed option accessors; each consumes its key so leftovers are typos ----

    private static String stringOpt(Map<String, String> opts, String key, String fallback) {
        String value = opts.remove(key);
        return value == null ? fallback : value;
    }

    private static int intOpt(Map<String, String> opts, String key, int fallback) {
        String value = opts.remove(key);
        try {
            return value == null ? fallback : Integer.parseInt(value.replace("_", ""));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("--" + key + " must be an integer, got '" + value + "'");
        }
    }

    private static long longOpt(Map<String, String> opts, String key, long fallback) {
        String value = opts.remove(key);
        try {
            return value == null ? fallback : Long.parseLong(value.replace("_", ""));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("--" + key + " must be an integer, got '" + value + "'");
        }
    }

    private static double doubleOpt(Map<String, String> opts, String key, double fallback) {
        String value = opts.remove(key);
        try {
            return value == null ? fallback : Double.parseDouble(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("--" + key + " must be a number, got '" + value + "'");
        }
    }

    private static boolean boolOpt(Map<String, String> opts, String key, boolean fallback) {
        String value = opts.remove(key);
        return value == null ? fallback : Boolean.parseBoolean(value);
    }

    private static Path pathOpt(Map<String, String> opts, String key) {
        String value = opts.remove(key);
        return value == null || value.isBlank() ? null : Path.of(value);
    }

    private static Instant instantOpt(Map<String, String> opts, String key, Instant fallback) {
        String value = opts.remove(key);
        try {
            return value == null ? fallback : com.rmtronics.edr.common.Timestamps.parse(value);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("--" + key + " must be an ISO-8601 instant, got '" + value + "'");
        }
    }

    private static Duration durationOpt(Map<String, String> opts, String key, Duration fallback) {
        String value = opts.remove(key);
        try {
            return value == null ? fallback : Duration.parse(value);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("--" + key + " must be an ISO-8601 duration (e.g. PT10M), got '"
                    + value + "'");
        }
    }

    private static <E extends Enum<E>> E enumOpt(Map<String, String> opts, String key, Class<E> type, E fallback) {
        String value = opts.remove(key);
        if (value == null) {
            return fallback;
        }
        try {
            return Enum.valueOf(type, value);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("--" + key + " must be one of "
                    + java.util.Arrays.toString(type.getEnumConstants()) + ", got '" + value + "'");
        }
    }

    private static Mix mixOpt(Map<String, String> opts) {
        String value = opts.remove("mix");
        Mix mix = new Mix(20, 50, 25, 5);
        if (value == null) {
            return mix;
        }
        int process = mix.process();
        int file = mix.file();
        int network = mix.network();
        int sensor = mix.sensor();
        for (String part : value.split(",")) {
            String[] kv = part.split("=", 2);
            if (kv.length != 2) {
                throw new IllegalArgumentException("--mix entry '" + part + "' must be <class>=<weight>");
            }
            int weight;
            try {
                weight = Integer.parseInt(kv[1].trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("--mix weight for '" + kv[0] + "' must be an integer");
            }
            switch (kv[0].trim()) {
                case "process" -> process = weight;
                case "file" -> file = weight;
                case "network" -> network = weight;
                case "sensor" -> sensor = weight;
                default -> throw new IllegalArgumentException("--mix has no class '" + kv[0]
                        + "' — expected process, file, network or sensor");
            }
        }
        return new Mix(process, file, network, sensor);
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException(message);
        }
    }
}
