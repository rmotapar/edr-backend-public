package com.rmtronics.edr.spark;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;

/**
 * The S3A credentials for {@code spark.eventLog.dir}, and for nothing else.
 *
 * <p>The obvious configuration — {@code EnvironmentVariableCredentialsProvider} reading
 * {@code AWS_ACCESS_KEY_ID} — cannot be used here, for two reasons that only show up once
 * more than one job is instrumented:
 *
 * <ul>
 *   <li>{@code edr-report} already sets {@code AWS_ACCESS_KEY_ID} to the key for the
 *       {@code reports} bucket, which is what it writes customer reports with. Pointing
 *       S3A at the same variable would either steal that key for the event log or hand
 *       the report writer a key scoped to a bucket it must not use. Both are silent.
 *   <li>Every job's Iceberg catalog reaches MinIO with credentials <em>vended</em> by
 *       Lakekeeper. Leaving a standard AWS key pair in the environment gives the SDK's
 *       default chain something to fall back on if vending ever half-works, which turns
 *       a clear credential-vending failure into a confusing {@code AccessDenied}.
 * </ul>
 *
 * <p>Naming the variables after their one purpose removes both. The event-log key is
 * scoped to the {@code airflow-logs} bucket and can reach nothing else, so even a
 * misconfiguration cannot write anywhere it should not.
 *
 * <p>S3A instantiates this by reflection from
 * {@code fs.s3a.aws.credentials.provider}; a public no-arg constructor is the contract.
 */
public final class EventLogCredentialsProvider implements AwsCredentialsProvider {

    public static final String ACCESS_KEY_ENV = "SPARK_EVENTLOG_ACCESS_KEY";
    public static final String SECRET_KEY_ENV = "SPARK_EVENTLOG_SECRET_KEY";

    @Override
    public AwsCredentials resolveCredentials() {
        String accessKey = System.getenv(ACCESS_KEY_ENV);
        String secretKey = System.getenv(SECRET_KEY_ENV);
        if (accessKey == null || accessKey.isBlank() || secretKey == null || secretKey.isBlank()) {
            // names only, never values — and loud, because the alternative is a driver
            // that starts fine and loses its event log
            throw new IllegalStateException(
                    ACCESS_KEY_ENV + "/" + SECRET_KEY_ENV + " are not set; the Spark event log"
                            + " cannot be written. They come from the minio-spark-events secret"
                            + " — see components/secrets/README.md §4f in infra-setup.");
        }
        return AwsBasicCredentials.create(accessKey, secretKey);
    }

    @Override
    public String toString() {
        return "EventLogCredentialsProvider[" + ACCESS_KEY_ENV + "]";
    }
}
