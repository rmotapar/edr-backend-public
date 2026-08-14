package com.rmtronics.edr.detect.flink;

import com.rmtronics.edr.common.Tables;
import com.rmtronics.edr.flink.IcebergCatalogConfig;

import java.nio.file.Path;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Everything the Flink detection run is told from outside, resolved as
 * <b>flag &gt; environment &gt; default</b>.
 *
 * <p>The resolution order differs from {@code detect-spark}'s {@code JobOptions} on purpose,
 * and the difference is the deployment model rather than taste. spark-submit owns the Spark
 * job's environment, so that job carries no environment-specific defaults at all. A Flink
 * application-mode deployment has no equivalent: the catalog address is a manifest concern
 * and the catalog token is a Kubernetes Secret, which belongs in {@code env.valueFrom} and
 * not in a command line that shows up in {@code kubectl describe} and in the Flink UI. So
 * this follows {@code IngestConfig} — the other job deployed the same way — rather than its
 * own engine's sibling.
 */
public record DetectConfig(
        LocalDate reportDate,
        Path rulesDir,
        String runId,
        String catalogName,
        IcebergCatalogConfig catalog,
        String eventsTable,
        String detectionsTable,
        String ruleRunsTable,
        int maxPartials,
        int parallelism,
        int writeParallelism) {

    /** flag, environment variable, default — also the source of the usage message. */
    private static final String[][] OPTIONS = {
            // empty default, resolved to yesterday UTC below: the literal string cannot be a
            // date, because this table is static and the answer changes daily
            {"report-date", "REPORT_DATE", ""},
            {"rules-dir", "RULES_DIR", "/opt/rules"},
            {"run-id", "RUN_ID", ""},
            {"catalog-name", "ICEBERG_CATALOG_NAME", "edr"},
            {"catalog-uri", "ICEBERG_CATALOG_URI", "http://lakekeeper.primary.svc.cluster.local:8181/catalog"},
            {"warehouse", "ICEBERG_WAREHOUSE", "scratch"},
            {"catalog-token", "LAKEKEEPER_TOKEN", ""},
            {"s3-endpoint", "S3_ENDPOINT", "https://truenas.example.com:9000"},
            {"s3-region", "S3_REGION", "us-east-1"},
            {"events-table", "EVENTS_TABLE", Tables.EVENTS},
            {"detections-table", "DETECTIONS_TABLE", Tables.DETECTIONS},
            {"rule-runs-table", "RULE_RUNS_TABLE", Tables.RULE_RUNS},
            {"max-partials", "MAX_PARTIALS", "10000"},
            // 0 means "let the cluster decide". Pin it for a measured run: Flink 2.x defaults
            // to the Adaptive Batch Scheduler, which derives parallelism per vertex at
            // runtime, and an unpinned Flink run compared against a pinned Spark run measures
            // the two schedulers rather than the two engines.
            {"parallelism", "PARALLELISM", "0"},
            {"write-parallelism", "WRITE_PARALLELISM", "0"},
    };

    public static DetectConfig from(String[] args) {
        Map<String, String> flags = parseFlags(args);
        LocalDate reportDate = reportDate(resolve(flags, "report-date"));
        return new DetectConfig(
                reportDate,
                Path.of(resolve(flags, "rules-dir")),
                runId(resolve(flags, "run-id"), reportDate),
                resolve(flags, "catalog-name"),
                new IcebergCatalogConfig(
                        resolve(flags, "catalog-uri"),
                        resolve(flags, "warehouse"),
                        resolve(flags, "catalog-token"),
                        resolve(flags, "s3-endpoint"),
                        resolve(flags, "s3-region")),
                resolve(flags, "events-table"),
                resolve(flags, "detections-table"),
                resolve(flags, "rule-runs-table"),
                positiveInt(resolve(flags, "max-partials"), "max-partials"),
                integer(resolve(flags, "parallelism"), "parallelism"),
                integer(resolve(flags, "write-parallelism"), "write-parallelism"));
    }

    /**
     * Defaults to yesterday UTC, matching {@code detect-spark} and the report job: the
     * Airflow templates carry no Jinja because a date macro is undefined for a manually
     * triggered run in Airflow 3 and fails the task at render time.
     *
     * <p>A blank value defaults. A <b>malformed</b> one fails, loudly — defaulting must never
     * soften a typo into silently reporting on the wrong day.
     */
    static LocalDate reportDate(String value) {
        if (value.isBlank()) {
            return LocalDate.now(ZoneOffset.UTC).minusDays(1);
        }
        try {
            return LocalDate.parse(value.trim());
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException(
                    "--report-date '" + value + "' is not an ISO date (yyyy-mm-dd)\n" + usage(), e);
        }
    }

    /**
     * Deterministic by default, and <b>engine-qualified</b>: a re-run of a date is the same
     * logical run, so {@code rule_runs} shows both attempts under one id — but a Flink run and
     * a Spark run of the same date are two different runs of two different engines, and the
     * bake-off needs to tell them apart in the audit table. Detections stay comparable
     * regardless, because {@code detection_id} is derived from the finding, not from the run.
     */
    static String runId(String value, LocalDate reportDate) {
        return value.isBlank() ? "detect-flink-" + reportDate : value;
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
        return "usage: DetectionJob [--flag value ...]\n"
                + Arrays.stream(OPTIONS)
                .map(option -> "  --%-18s env %-24s default %s".formatted(
                        option[0], option[1],
                        option[2].isEmpty() ? "(derived)" : option[2]))
                .collect(Collectors.joining("\n"));
    }
}
