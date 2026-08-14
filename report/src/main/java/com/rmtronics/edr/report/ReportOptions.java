package com.rmtronics.edr.report;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Everything the job is told from outside, with the deployed defaults baked in so a
 * CronJob spec is one flag long. Credentials are deliberately NOT here: they arrive
 * through the environment, which keeps them out of the pod spec's args, out of the
 * process table and out of any log line that echoes the invocation.
 */
public record ReportOptions(
        LocalDate reportDate,
        /* null = report on the most recent run for that date */ String runId,
        String catalog,
        String bucket,
        String prefix,
        String s3Endpoint,
        String s3Region,
        String pgUrl,
        String pgUser) {

    public static final String DEFAULT_CATALOG = "lakehouse";
    public static final String DEFAULT_BUCKET = "reports";
    public static final String DEFAULT_PREFIX = "daily";
    // https, not http: the MinIO in front of this cluster rejects plaintext
    public static final String DEFAULT_S3_ENDPOINT = "https://truenas.example.com:9000";
    public static final String DEFAULT_S3_REGION = "us-east-1";
    public static final String DEFAULT_PG_URL =
            "jdbc:postgresql://reports-pg-rw.primary.svc.cluster.local:5432/reports";
    public static final String DEFAULT_PG_USER = "reports";

    public static final String USAGE = """
            Usage: ReportJob --report-date YYYY-MM-DD [options]
              --report-date   the day to report on (ISO date, UTC; default: yesterday)
              --run-id        detection run to report; default: latest run for that date
              --catalog       Iceberg catalog name           (default %s)
              --bucket        object-store bucket            (default %s)
              --prefix        key prefix within the bucket   (default %s)
              --s3-endpoint   S3/MinIO endpoint              (default %s)
              --s3-region     S3 region                      (default %s)
              --pg-url        JDBC url of the report index   (default %s)
              --pg-user       Postgres user                  (default %s)
            Credentials come from the environment:
              AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY (or MINIO_ACCESS_KEY / MINIO_SECRET_KEY)
              PGPASSWORD
            """.formatted(DEFAULT_CATALOG, DEFAULT_BUCKET, DEFAULT_PREFIX, DEFAULT_S3_ENDPOINT,
            DEFAULT_S3_REGION, DEFAULT_PG_URL, DEFAULT_PG_USER);

    public static ReportOptions parse(String[] args) {
        Map<String, String> flags = new LinkedHashMap<>();
        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if (!arg.startsWith("--")) {
                throw new IllegalArgumentException("Unexpected argument '" + arg + "'\n" + USAGE);
            }
            // --flag=value and --flag value both work; k8s manifests tend to write the first,
            // humans the second, and neither should have to remember which we accept.
            int eq = arg.indexOf('=');
            if (eq >= 0) {
                flags.put(arg.substring(2, eq), arg.substring(eq + 1));
            } else if (i + 1 < args.length) {
                flags.put(arg.substring(2), args[++i]);
            } else {
                throw new IllegalArgumentException("Flag '" + arg + "' needs a value\n" + USAGE);
            }
        }

        // Defaults to yesterday UTC rather than being required, matching DetectionJob. The
        // Airflow template that submits this carries no Jinja — date macros are undefined
        // for manual runs in Airflow 3 — so a required flag would fail the scheduled
        // publish_reports task every night with nothing to supply it.
        String reportDate = flags.get("report-date");
        if (reportDate == null || reportDate.isBlank()) {
            reportDate = LocalDate.now(java.time.ZoneOffset.UTC).minusDays(1).toString();
        }
        return new ReportOptions(
                LocalDate.parse(reportDate),
                flags.get("run-id"),
                flags.getOrDefault("catalog", DEFAULT_CATALOG),
                flags.getOrDefault("bucket", DEFAULT_BUCKET),
                flags.getOrDefault("prefix", DEFAULT_PREFIX),
                flags.getOrDefault("s3-endpoint", DEFAULT_S3_ENDPOINT),
                flags.getOrDefault("s3-region", DEFAULT_S3_REGION),
                flags.getOrDefault("pg-url", DEFAULT_PG_URL),
                flags.getOrDefault("pg-user", DEFAULT_PG_USER));
    }

    /** The report window is a UTC calendar day; sensors span timezones, the report does not. */
    public Instant windowStart() {
        return reportDate.atStartOfDay(ZoneOffset.UTC).toInstant();
    }

    public Instant windowEnd() {
        return reportDate.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant();
    }

    /** Fully-qualified table name for Spark SQL: the catalog is a flag, the rest is fixed. */
    public String table(String name) {
        return catalog + "." + name;
    }
}
