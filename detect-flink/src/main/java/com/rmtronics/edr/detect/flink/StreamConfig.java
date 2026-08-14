package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.common.Tables;
import com.rmtronics.edr.flink.IcebergCatalogConfig;

import java.nio.file.Path;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Everything the streaming detection job is told from outside, resolved as
 * <b>flag &gt; environment &gt; default</b> — the same contract as {@link DetectConfig},
 * for the same reason: this deploys as a FlinkDeployment, where the catalog token is a
 * Kubernetes Secret that belongs in {@code env.valueFrom}, not on a command line.
 */
public record StreamConfig(
        Path rulesDir,
        String runId,
        String catalogName,
        IcebergCatalogConfig catalog,
        String detectionsTable,
        String streamTable,
        String bootstrapServers,
        String topic,
        String groupId,
        String startingOffsets,
        Duration checkpointInterval,
        Duration idleTtl,
        int maxPartials,
        int parallelism) {

    private static final String[][] OPTIONS = {
            {"rules-dir", "RULES_DIR", "/opt/rules"},
            // constant, not date-derived: this is one continuous run, not a daily one, and
            // the comparison queries filter on it
            {"run-id", "RUN_ID", "detect-stream"},
            {"catalog-name", "ICEBERG_CATALOG_NAME", "edr"},
            {"catalog-uri", "ICEBERG_CATALOG_URI", "http://lakekeeper.primary.svc.cluster.local:8181/catalog"},
            {"warehouse", "ICEBERG_WAREHOUSE", "scratch"},
            {"catalog-token", "LAKEKEEPER_TOKEN", ""},
            {"s3-endpoint", "S3_ENDPOINT", "https://truenas.example.com:9000"},
            {"s3-region", "S3_REGION", "us-east-1"},
            // the batch detections table is the SCHEMA TEMPLATE for the stream table,
            // never written to by this job
            {"detections-table", "DETECTIONS_TABLE", Tables.DETECTIONS},
            {"stream-table", "STREAM_TABLE", Tables.DETECTIONS_STREAM},
            {"bootstrap-servers", "KAFKA_BOOTSTRAP", "talos-demos-kafka-bootstrap.primary.svc.cluster.local:9092"},
            {"topic", "KAFKA_TOPIC", "edr-events"},
            // own group: ingest's offsets and this job's are unrelated by design
            {"group-id", "KAFKA_GROUP", "edr-detect-stream"},
            {"starting-offsets", "STARTING_OFFSETS", "committed"},
            {"checkpoint-interval", "CHECKPOINT_INTERVAL", "60s"},
            // how long an idle sensor keeps an empty session before eviction; live partials
            // always pin the session regardless
            {"idle-ttl", "IDLE_TTL", "PT1H"},
            {"max-partials", "MAX_PARTIALS", "10000"},
            {"parallelism", "PARALLELISM", "0"},
    };

    public static StreamConfig from(String[] args) {
        Map<String, String> flags = parseFlags(args);
        return new StreamConfig(
                Path.of(resolve(flags, "rules-dir")),
                resolve(flags, "run-id"),
                resolve(flags, "catalog-name"),
                new IcebergCatalogConfig(
                        resolve(flags, "catalog-uri"),
                        resolve(flags, "warehouse"),
                        resolve(flags, "catalog-token"),
                        resolve(flags, "s3-endpoint"),
                        resolve(flags, "s3-region")),
                resolve(flags, "detections-table"),
                resolve(flags, "stream-table"),
                resolve(flags, "bootstrap-servers"),
                resolve(flags, "topic"),
                resolve(flags, "group-id"),
                resolve(flags, "starting-offsets"),
                duration(resolve(flags, "checkpoint-interval"), "checkpoint-interval"),
                duration(resolve(flags, "idle-ttl"), "idle-ttl"),
                positiveInt(resolve(flags, "max-partials"), "max-partials"),
                integer(resolve(flags, "parallelism"), "parallelism"));
    }

    /** Accepts ISO-8601 ("PT1H") or bare/suffixed seconds ("60s", "60"). */
    static Duration duration(String value, String name) {
        String v = value.trim();
        try {
            if (v.regionMatches(true, 0, "PT", 0, 2)) {
                return Duration.parse(v.toUpperCase(Locale.ROOT));
            }
            String digits = v.endsWith("s") ? v.substring(0, v.length() - 1) : v;
            return Duration.ofSeconds(Long.parseLong(digits));
        } catch (NumberFormatException | DateTimeParseException e) {
            throw new IllegalArgumentException(
                    "--" + name + ": cannot read '" + value + "' as a duration\n" + usage(), e);
        }
    }

    // parseFlags, resolve, option, positiveInt, integer, usage: copied from DetectConfig
    // (they are private there; duplicating ~60 lines beats widening a config class's
    // internals across jobs)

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

    private static int positiveInt(String value, String name) {
        int parsed = integer(value, name);
        if (parsed <= 0) {
            throw new IllegalArgumentException("--" + name + " must be positive, got " + parsed);
        }
        return parsed;
    }

    private static int integer(String value, String name) {
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "--" + name + ": cannot read '" + value + "' as an integer\n" + usage(), e);
        }
    }

    static String usage() {
        return "usage: StreamingDetectionJob [--flag value ...]\n"
                + Arrays.stream(OPTIONS)
                .map(option -> "  --%-18s env %-24s default %s".formatted(
                        option[0], option[1],
                        option[2].isEmpty() ? "(derived)" : option[2]))
                .collect(Collectors.joining("\n"));
    }
}
