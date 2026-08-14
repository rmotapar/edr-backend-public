package com.rmtronics.edr.detect;

import com.rmtronics.edr.common.Timestamps;
import com.rmtronics.edr.detect.core.ScanWindow;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * Everything the daily run is told from outside. Deliberately small: the Spark and
 * Iceberg wiring ({@code spark.sql.catalog.*}, executor sizing, shuffle partitions)
 * belongs to the submitter — spark-submit flags and the k8s CronJob spec — so the job
 * carries no environment-specific defaults it could silently disagree with. The one
 * exception is {@code --catalog}, because the job has to name the tables it reads and
 * writes.
 *
 * @param window       the slice of {@code edr.events} to read. Either the report date's
 *                     72h daily window or, when {@code --window-end}/{@code --window-hours}
 *                     are given, an explicit window ending at a chosen instant — the
 *                     "what just landed" shape, whose cost and whose limits
 *                     {@link ScanWindow#endingAt} documents.
 * @param rulesDir     directory of rule YAML, mounted from the git-backed registry
 * @param runId        audit identity written into every detection and the rule_runs row
 * @param catalog      Spark catalog name the tables live under, e.g. {@code lakehouse.edr.events}
 * @param maxPartials  per-rule, per-sensor cap on live partial matches
 * @param bootstrapDdl create the tables first — for a fresh environment or a DR restore
 * @param sensorId     null = whole fleet; set = scope the scan to one sensor (diagnostics,
 *                     incident replay). Blank collapses to null so the on-demand Airflow
 *                     template can always render the flag. Writes stay safe either way —
 *                     the anti-join and the deterministic detection_id do not change —
 *                     but the default run id gains a sensor suffix so rule_runs never
 *                     shows a whole-fleet run whose scan covered one sensor.
 */
public record JobOptions(
        ScanWindow window,
        Path rulesDir,
        String runId,
        String catalog,
        int maxPartials,
        boolean bootstrapDdl,
        String sensorId) {

    public static final String USAGE = """
            DetectionJob [options]

              --report-date <yyyy-mm-dd>  default: yesterday UTC
              --window-end <instant>      scan [end-hours, end) instead of the report day's
                                          72h window; ISO-8601, default now UTC
              --window-hours <1..72>      length of that window; default 2. Either window
                                          flag turns the explicit window on, and neither
                                          may be combined with --report-date.
              --rules-dir <path>          default /opt/rules
              --run-id <id>               default detect-<report-date>
              --catalog <name>            default lakehouse
              --max-partials <n>          default 10000, per rule per sensor
              --bootstrap-ddl             create the edr tables before running
              --sensor-id <id>            scope the run to one sensor; blank/absent = all
            """;

    /**
     * The explicit window's ceiling. Above this the daily window is both cheaper and more
     * correct — it aligns to day partitions and carries the full 48h lookback — so a larger
     * value is a sign the caller wanted {@code --report-date} and should hear about it.
     */
    public static final int MAX_WINDOW_HOURS = 72;

    /** What an on-demand run means by "recent" when only {@code --window-end} is given. */
    public static final int DEFAULT_WINDOW_HOURS = 2;

    /**
     * Minutes, not seconds: two windowed runs a minute apart are two different questions and
     * deserve two audit rows, while two submissions of the same minute are a retry of one.
     */
    private static final DateTimeFormatter WINDOW_STAMP = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmm");

    private static final String REPORT_DATE = "report-date";
    private static final String WINDOW_END = "window-end";
    private static final String WINDOW_HOURS = "window-hours";
    private static final String RULES_DIR = "rules-dir";
    private static final String RUN_ID = "run-id";
    private static final String CATALOG = "catalog";
    private static final String MAX_PARTIALS = "max-partials";
    private static final String BOOTSTRAP_DDL = "bootstrap-ddl";
    private static final String SENSOR_ID = "sensor-id";

    private static final Set<String> KNOWN = Set.of(
            REPORT_DATE, WINDOW_END, WINDOW_HOURS, RULES_DIR, RUN_ID, CATALOG,
            MAX_PARTIALS, BOOTSTRAP_DDL, SENSOR_ID);

    /** Flags that stand alone; everything else consumes the next argument. */
    private static final Set<String> VALUELESS = Set.of(BOOTSTRAP_DDL);

    /** The flags the on-demand template renders from a form field that may be empty. */
    private static final Set<String> BLANK_MEANS_ABSENT =
            Set.of(REPORT_DATE, WINDOW_END, WINDOW_HOURS, SENSOR_ID);

    public JobOptions {
        if (maxPartials <= 0) {
            throw new IllegalArgumentException("--max-partials must be positive, got " + maxPartials);
        }
    }

    /** The day this run files under; every caller that had a report date still has one. */
    public LocalDate reportDate() {
        return window.reportDate();
    }

    /** Accepts both {@code --flag value} and {@code --flag=value}; spark-submit users write either. */
    public static JobOptions parse(String[] args) {
        Map<String, String> flags = new LinkedHashMap<>();
        for (int i = 0; i < args.length; i++) {
            String argument = args[i];
            if (!argument.startsWith("--")) {
                throw usage("unexpected argument '" + argument + "'");
            }
            String name;
            String value;
            int equals = argument.indexOf('=');
            if (equals >= 0) {
                name = argument.substring(2, equals);
                value = argument.substring(equals + 1);
            } else {
                name = argument.substring(2);
                if (VALUELESS.contains(name)) {
                    value = "true";
                } else if (i + 1 < args.length) {
                    value = args[++i];
                } else {
                    throw usage("--" + name + " needs a value");
                }
            }
            if (!KNOWN.contains(name)) {
                throw usage("unknown flag '--" + name + "'");
            }
            flags.put(name, value);
        }

        // The on-demand Airflow template renders every one of these flags on every run,
        // because a SparkApplication's arguments are a fixed list and Jinja can blank a
        // value but cannot delete an entry. So a form field the operator left empty arrives
        // as --flag= rather than as no flag at all, and "empty means the default" has to be
        // true here or the template would need one variant per combination of fields.
        // Deliberately not applied to --catalog or --max-partials: those are submitter
        // configuration, and a blank one is a broken manifest rather than an unset form.
        BLANK_MEANS_ABSENT.forEach(name -> {
            String value = flags.get(name);
            if (value != null && value.isBlank()) {
                flags.remove(name);
            }
        });

        String sensorId = flags.get(SENSOR_ID);

        ScanWindow window;
        String windowSuffix;
        if (flags.containsKey(WINDOW_END) || flags.containsKey(WINDOW_HOURS)) {
            // Refused rather than resolved by precedence. The two say different things about
            // which slice of the table was read, and a run whose audit row names a date it
            // did not scan is worse than a run that failed at startup.
            if (flags.containsKey(REPORT_DATE)) {
                throw usage("--report-date cannot be combined with --window-end/--window-hours:"
                        + " the explicit window derives its report date from --window-end");
            }
            Instant end = instant(flags.get(WINDOW_END));
            int hours = windowHours(flags.get(WINDOW_HOURS));
            window = ScanWindow.endingAt(end, Duration.ofHours(hours));
            // the run id has to say so. rule_runs is read as "what did this run cover", and a
            // 2h scan filed under the same id as the nightly's 72h one would misreport both.
            windowSuffix = "-w" + hours + "h-"
                    + WINDOW_STAMP.format(end.atZone(java.time.ZoneOffset.UTC));
        } else {
            // Defaults to yesterday UTC rather than being required, because the Airflow
            // template that submits this job carries no Jinja: date macros are undefined for
            // manually-triggered runs in Airflow 3 (they have no logical_date) and would fail
            // the task at render time. Yesterday is also what a daily run means.
            String rawDate = flags.getOrDefault(
                    REPORT_DATE, LocalDate.now(java.time.ZoneOffset.UTC).minusDays(1).toString());
            try {
                window = ScanWindow.forReportDate(LocalDate.parse(rawDate));
            } catch (DateTimeParseException e) {
                throw usage("--report-date '" + rawDate + "' is not an ISO date (yyyy-mm-dd)");
            }
            windowSuffix = "";
        }

        return new JobOptions(
                window,
                Path.of(flags.getOrDefault(RULES_DIR, "/opt/rules")),
                // deterministic by default: a re-run of a date is the same logical run, and
                // rule_runs then shows both attempts under one id rather than two unrelated
                // ones. A sensor-scoped or windowed run is a different logical run and must not be.
                flags.getOrDefault(RUN_ID, "detect-" + window.reportDate() + windowSuffix
                        + (sensorId == null ? "" : "-sensor-" + sensorId)),
                flags.getOrDefault(CATALOG, "lakehouse"),
                positiveInt(flags.getOrDefault(MAX_PARTIALS, "10000")),
                Boolean.parseBoolean(flags.getOrDefault(BOOTSTRAP_DDL, "false")),
                sensorId);
    }

    /** Absent means now: a windowed run asked for by --window-hours alone means "just now". */
    private static Instant instant(String value) {
        if (value == null) {
            return Instant.now();
        }
        try {
            return Timestamps.parse(value.trim());
        } catch (DateTimeParseException e) {
            throw usage("--window-end '" + value + "' is not an ISO-8601 instant"
                    + " (e.g. 2026-08-10T18:00:00Z)");
        }
    }

    private static int windowHours(String value) {
        if (value == null) {
            return DEFAULT_WINDOW_HOURS;
        }
        int hours;
        try {
            hours = Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw usage("--window-hours '" + value + "' is not a number");
        }
        if (hours < 1 || hours > MAX_WINDOW_HOURS) {
            throw usage("--window-hours must be between 1 and " + MAX_WINDOW_HOURS
                    + ", got " + hours + " — beyond that, --report-date's daily window is"
                    + " cheaper and carries the full 48h lookback");
        }
        return hours;
    }

    private static int positiveInt(String value) {
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw usage("--max-partials '" + value + "' is not a number");
        }
    }

    private static IllegalArgumentException usage(String message) {
        return new IllegalArgumentException(message + "\n\n" + USAGE);
    }
}
