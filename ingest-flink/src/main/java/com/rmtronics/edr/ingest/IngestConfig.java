package com.rmtronics.edr.ingest;

import com.rmtronics.edr.flink.IcebergCatalogConfig;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Every knob the job has, resolved as <b>flag &gt; environment &gt; default</b>.
 *
 * <p>Both channels exist because both are how this gets deployed: the FlinkDeployment
 * manifest passes {@code args}, but the catalog token comes from a Kubernetes Secret, and a
 * secret belongs in {@code env.valueFrom.secretKeyRef} rather than in a command line that
 * shows up in {@code kubectl describe} and in the Flink UI. Defaults are the live homelab
 * addresses, so an unconfigured {@code flink run} of this jar hits the real cluster —
 * useful for a demo, and the reason the defaults are worth reading before changing them.
 */
public record IngestConfig(
        String bootstrapServers,
        String topic,
        String groupId,
        String startingOffsets,
        String catalogName,
        String catalogUri,
        String warehouse,
        String catalogToken,
        String s3Endpoint,
        String s3Region,
        String eventsTable,
        String dlqTable,
        Duration checkpointInterval,
        boolean dedup,
        Duration dedupTtl,
        int parallelism,
        int writeParallelism) {

    /** flag, environment variable, default — also the source of the usage message. */
    private static final String[][] OPTIONS = {
            {"bootstrap-servers", "KAFKA_BOOTSTRAP_SERVERS",
                    "talos-demos-kafka-bootstrap.primary.svc.cluster.local:9092"},
            {"topic", "KAFKA_TOPIC", "edr-events"},
            {"group-id", "KAFKA_GROUP_ID", "edr-ingest"},
            {"starting-offsets", "KAFKA_STARTING_OFFSETS", "earliest"},
            {"catalog-name", "ICEBERG_CATALOG_NAME", "edr"},
            {"catalog-uri", "ICEBERG_CATALOG_URI", "http://lakekeeper.primary.svc.cluster.local:8181/catalog"},
            {"warehouse", "ICEBERG_WAREHOUSE", "scratch"},
            {"catalog-token", "LAKEKEEPER_TOKEN", ""},
            {"s3-endpoint", "S3_ENDPOINT", "https://truenas.example.com:9000"},
            {"s3-region", "S3_REGION", "us-east-1"},
            {"events-table", "EVENTS_TABLE", com.rmtronics.edr.common.Tables.EVENTS},
            {"dlq-table", "DLQ_TABLE", com.rmtronics.edr.common.Tables.DLQ},
            {"checkpoint-interval", "CHECKPOINT_INTERVAL", "5m"},
            // OFF by default. Ingest dedup is an optimisation, never a correctness
            // mechanism — the table's contract is at-least-once and the detection query
            // deduplicates exactly over a bounded snapshot. Measured 2026-08-06 it was the
            // ingest path's ONLY network shuffle and its sole bottleneck (100% busy while
            // the Iceberg sink sat under 7%). Turn it on to spend throughput on suppressing
            // producer retries at the door; leave it off and they land in the table and are
            // removed at detection time. See docs/INGEST-THROUGHPUT.md.
            {"dedup", "DEDUP", "false"},
            {"dedup-ttl", "DEDUP_TTL", "5m"}, // only consulted when --dedup true
            {"parallelism", "PARALLELISM", "0"},
            {"write-parallelism", "WRITE_PARALLELISM", "0"},
    };

    public static IngestConfig from(String[] args) {
        Map<String, String> flags = parseFlags(args);
        return new IngestConfig(
                resolve(flags, "bootstrap-servers"),
                resolve(flags, "topic"),
                resolve(flags, "group-id"),
                resolve(flags, "starting-offsets"),
                resolve(flags, "catalog-name"),
                resolve(flags, "catalog-uri"),
                resolve(flags, "warehouse"),
                resolve(flags, "catalog-token"),
                resolve(flags, "s3-endpoint"),
                resolve(flags, "s3-region"),
                resolve(flags, "events-table"),
                resolve(flags, "dlq-table"),
                duration(resolve(flags, "checkpoint-interval"), "checkpoint-interval"),
                bool(resolve(flags, "dedup"), "dedup"),
                duration(resolve(flags, "dedup-ttl"), "dedup-ttl"),
                integer(resolve(flags, "parallelism"), "parallelism"),
                integer(resolve(flags, "write-parallelism"), "write-parallelism"));
    }

    /** Iceberg catalog properties for the Lakekeeper REST catalog; shared with detect-flink. */
    public Map<String, String> catalogProperties() {
        return new IcebergCatalogConfig(catalogUri, warehouse, catalogToken, s3Endpoint, s3Region)
                .properties();
    }

    private static Map<String, String> parseFlags(String[] args) {
        Map<String, String> flags = new LinkedHashMap<>();
        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if (!arg.startsWith("--")) {
                throw new IllegalArgumentException("expected a --flag, got '" + arg + "'\n" + usage());
            }
            String name = arg.substring(2);
            if (option(name) == null) {
                // fail loudly: a typo'd flag that is silently ignored looks exactly like a
                // deployment that is running with the wrong catalog
                throw new IllegalArgumentException("unknown flag --" + name + "\n" + usage());
            }
            if (i + 1 >= args.length) {
                throw new IllegalArgumentException("--" + name + " needs a value\n" + usage());
            }
            flags.put(name, args[++i]);
        }
        return flags;
    }

    private static String resolve(Map<String, String> flags, String name) {
        String[] option = option(name);
        String value = flags.get(name);
        if (value == null) {
            value = System.getenv(option[1]);
        }
        return value == null ? option[2] : value;
    }

    private static String[] option(String name) {
        for (String[] option : OPTIONS) {
            if (option[0].equals(name)) {
                return option;
            }
        }
        return null;
    }

    /** Strict on purpose: a typo'd "yes" silently reading as false would change the topology. */
    static boolean bool(String value, String name) {
        String text = value.trim().toLowerCase(java.util.Locale.ROOT);
        if (text.equals("true")) {
            return true;
        }
        if (text.equals("false")) {
            return false;
        }
        throw new IllegalArgumentException("--" + name + " must be true or false, got '" + value + "'");
    }

    /** Accepts {@code 30s}, {@code 5m}, {@code 24h}, {@code 500ms} and ISO-8601 {@code PT5M}. */
    static Duration duration(String value, String name) {
        String text = value.trim();
        try {
            if (text.startsWith("P") || text.startsWith("p")) {
                return Duration.parse(text);
            }
            if (text.endsWith("ms")) {
                return Duration.ofMillis(Long.parseLong(text.substring(0, text.length() - 2).trim()));
            }
            char unit = text.isEmpty() ? '?' : text.charAt(text.length() - 1);
            long amount = Long.parseLong(text.substring(0, text.length() - 1).trim());
            return switch (unit) {
                case 's' -> Duration.ofSeconds(amount);
                case 'm' -> Duration.ofMinutes(amount);
                case 'h' -> Duration.ofHours(amount);
                default -> throw new IllegalArgumentException("unit must be ms, s, m or h");
            };
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("--" + name + ": cannot read '" + value + "' as a duration", e);
        }
    }

    private static int integer(String value, String name) {
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("--" + name + ": cannot read '" + value + "' as an integer", e);
        }
    }

    static String usage() {
        return "usage: IngestJob [--flag value ...]\n"
                + java.util.Arrays.stream(OPTIONS)
                .map(option -> "  --%-20s env %-24s default %s"
                        .formatted(option[0], option[1], option[2].isEmpty() ? "(none)" : option[2]))
                .collect(Collectors.joining("\n"));
    }
}
