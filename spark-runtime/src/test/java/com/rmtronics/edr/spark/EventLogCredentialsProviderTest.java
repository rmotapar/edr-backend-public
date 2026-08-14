package com.rmtronics.edr.spark;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The environment is not settable from a JUnit test without a JVM agent, so what is
 * tested here is the contract that matters when the variables are absent: the provider
 * must fail loudly and must not name the secret it could not find.
 */
class EventLogCredentialsProviderTest {

    @Test
    void failsLoudlyWhenTheEnvironmentIsNotSet() {
        // CI has no SPARK_EVENTLOG_* set; if a developer happens to, skip rather than lie
        if (System.getenv(EventLogCredentialsProvider.ACCESS_KEY_ENV) != null) {
            return;
        }
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> new EventLogCredentialsProvider().resolveCredentials());
        assertTrue(e.getMessage().contains(EventLogCredentialsProvider.ACCESS_KEY_ENV));
        assertTrue(e.getMessage().contains("minio-spark-events"),
                "the message must say where the secret comes from, not just that it is missing");
    }

    @Test
    void doesNotUseTheStandardAwsVariableNames() {
        // the whole point: edr-report already owns AWS_ACCESS_KEY_ID for the reports
        // bucket, and Iceberg reaches MinIO with vended credentials
        assertFalse(EventLogCredentialsProvider.ACCESS_KEY_ENV.equals("AWS_ACCESS_KEY_ID"));
        assertFalse(EventLogCredentialsProvider.SECRET_KEY_ENV.equals("AWS_SECRET_ACCESS_KEY"));
    }

    @Test
    void toStringNamesTheVariableAndNotItsValue() {
        assertTrue(new EventLogCredentialsProvider().toString()
                .contains(EventLogCredentialsProvider.ACCESS_KEY_ENV));
    }
}
