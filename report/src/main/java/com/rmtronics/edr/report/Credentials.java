package com.rmtronics.edr.report;

import java.util.Map;
import java.util.Optional;

/**
 * Secrets, read from the environment and never from a flag. Two accepted names per S3
 * key because the cluster's MinIO secrets are minted as MINIO_* while every AWS SDK
 * default provider chain and every third-party tool expects AWS_*; accepting both
 * removes a class of "the Job silently had no credentials" incident.
 *
 * <p>Nothing here has a toString that could leak into a log: the record is
 * deliberately not used as a log argument anywhere, and the accessors are the only way
 * to reach the values.
 */
public record Credentials(String s3AccessKey, String s3SecretKey, String pgPassword) {

    public static Credentials fromEnv() {
        return from(System.getenv());
    }

    public static Credentials from(Map<String, String> env) {
        return new Credentials(
                first(env, "AWS_ACCESS_KEY_ID", "MINIO_ACCESS_KEY"),
                first(env, "AWS_SECRET_ACCESS_KEY", "MINIO_SECRET_KEY"),
                env.get("PGPASSWORD"));
    }

    public boolean hasS3() {
        return s3AccessKey != null && !s3AccessKey.isBlank()
                && s3SecretKey != null && !s3SecretKey.isBlank();
    }

    public boolean hasPostgres() {
        return pgPassword != null && !pgPassword.isBlank();
    }

    /** Names only — the point of this method is to describe a failure without printing a secret. */
    public Optional<String> missingDescription() {
        if (!hasS3()) {
            return Optional.of("AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY (or MINIO_ACCESS_KEY/MINIO_SECRET_KEY)");
        }
        if (!hasPostgres()) {
            return Optional.of("PGPASSWORD");
        }
        return Optional.empty();
    }

    @Override
    public String toString() {
        return "Credentials[s3=" + (hasS3() ? "present" : "absent")
                + ", pg=" + (hasPostgres() ? "present" : "absent") + "]";
    }

    private static String first(Map<String, String> env, String preferred, String fallback) {
        String value = env.get(preferred);
        return (value == null || value.isBlank()) ? env.get(fallback) : value;
    }
}
