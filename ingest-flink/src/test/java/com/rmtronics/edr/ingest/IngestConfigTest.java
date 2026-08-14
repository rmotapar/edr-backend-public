package com.rmtronics.edr.ingest;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Configuration is deployment surface, so the failure that matters is the quiet one: a
 * mistyped flag that leaves the job running against the default catalog while the operator
 * believes it was redirected. These tests pin the loud alternative.
 */
class IngestConfigTest {

    @Test
    void defaultsAreTheDeployedHomelabAddresses() {
        IngestConfig config = IngestConfig.from(new String[0]);

        assertEquals("talos-demos-kafka-bootstrap.primary.svc.cluster.local:9092", config.bootstrapServers());
        assertEquals("edr-events", config.topic());
        assertEquals("edr-ingest", config.groupId());
        assertEquals("edr.events", config.eventsTable());
        assertEquals("edr.dlq_events", config.dlqTable());
        assertEquals(Duration.ofMinutes(5), config.checkpointInterval());
        // 5m, not 24h: retries arrive seconds apart and correctness lives in the
        // detection query, so the long horizon only bought RocksDB state
        assertEquals(Duration.ofMinutes(5), config.dedupTtl());
        // dedup is OFF by default: it is an optimisation, not a correctness mechanism,
        // and it was the ingest path's only shuffle and sole bottleneck when measured
        assertFalse(config.dedup());
    }

    @Test
    void flagsWin() {
        IngestConfig config = IngestConfig.from(new String[]{
                "--topic", "edr-events-replay", "--checkpoint-interval", "30s", "--parallelism", "4"});

        assertEquals("edr-events-replay", config.topic());
        assertEquals(Duration.ofSeconds(30), config.checkpointInterval());
        assertEquals(4, config.parallelism());
    }

    @Test
    void unknownFlagFailsLoudlyWithTheFullOptionList() {
        String message = assertThrows(IllegalArgumentException.class,
                () -> IngestConfig.from(new String[]{"--catalog-url", "http://x"})).getMessage();

        assertTrue(message.contains("unknown flag --catalog-url"), message);
        assertTrue(message.contains("--catalog-uri"), "usage should show the flag they meant");
    }

    @Test
    void flagWithoutAValueFails() {
        assertThrows(IllegalArgumentException.class, () -> IngestConfig.from(new String[]{"--topic"}));
    }

    @Test
    void durationsAcceptTheUnitsAnOperatorWillActuallyType() {
        assertEquals(Duration.ofMillis(500), IngestConfig.duration("500ms", "x"));
        assertEquals(Duration.ofSeconds(30), IngestConfig.duration("30s", "x"));
        assertEquals(Duration.ofMinutes(5), IngestConfig.duration("5m", "x"));
        assertEquals(Duration.ofHours(24), IngestConfig.duration("24h", "x"));
        assertEquals(Duration.ofMinutes(5), IngestConfig.duration("PT5M", "x"));
        assertThrows(IllegalArgumentException.class, () -> IngestConfig.duration("5 fortnights", "x"));
    }

    @Test
    void catalogPropertiesAskForVendedCredentialsAndPathStyleS3() {
        Map<String, String> properties = IngestConfig.from(new String[0]).catalogProperties();

        assertEquals("org.apache.iceberg.rest.RESTCatalog", properties.get("catalog-impl"));
        assertEquals("http://lakekeeper.primary.svc.cluster.local:8181/catalog", properties.get("uri"));
        assertEquals("scratch", properties.get("warehouse"));
        assertEquals("org.apache.iceberg.aws.s3.S3FileIO", properties.get("io-impl"));
        assertEquals("https://truenas.example.com:9000", properties.get("s3.endpoint"));
        assertEquals("true", properties.get("s3.path-style-access"));
        assertEquals("us-east-1", properties.get("client.region"));
        assertEquals("vended-credentials", properties.get("header.X-Iceberg-Access-Delegation"));
    }

    @Test
    void anAbsentTokenIsOmittedRatherThanSentEmpty() {
        // an empty `token` would still produce an Authorization header, and a bearer header
        // with no bearer is harder to diagnose than no header at all
        assertFalse(IngestConfig.from(new String[0]).catalogProperties().containsKey("token"));
        assertEquals("abc123",
                IngestConfig.from(new String[]{"--catalog-token", "abc123"}).catalogProperties().get("token"));
    }

    @Test
    void dedupCanBeTurnedOn() {
        assertTrue(IngestConfig.from(new String[]{"--dedup", "true"}).dedup());
    }

    @Test
    void dedupFlagIsStrict() {
        // "yes" quietly reading as false would change the job topology without saying so
        assertTrue(assertThrows(IllegalArgumentException.class,
                () -> IngestConfig.from(new String[]{"--dedup", "yes"}))
                .getMessage().contains("must be true or false"));
    }
}
