package com.rmtronics.edr.flink;

import org.apache.iceberg.CatalogProperties;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * How a Flink job addresses the Lakekeeper REST catalog and the MinIO behind it.
 *
 * <p>Shared by ingest and detection rather than configured twice: every entry below was
 * either a deliberate security decision or the fix for a live failure, and a second copy
 * would eventually disagree with this one in exactly the way nobody notices until a job
 * cannot commit.
 *
 * @param uri        Lakekeeper's catalog endpoint
 * @param warehouse  warehouse name inside the catalog, not a filesystem path
 * @param token      bearer token; blank means unauthenticated, which the catalog may allow
 * @param s3Endpoint MinIO endpoint the vended credentials are used against
 * @param s3Region   ignored by MinIO, but SigV4 signs it, so it must match the minting keys
 */
public record IcebergCatalogConfig(
        String uri,
        String warehouse,
        String token,
        String s3Endpoint,
        String s3Region) {

    /**
     * The S3 keys are string literals rather than {@code S3FileIOProperties} constants on
     * purpose: naming that class would load iceberg-aws on the submitting client, which does
     * not have the AWS SDK. The catalog resolves {@code io-impl} on the TaskManagers, where
     * it does.
     */
    public Map<String, String> properties() {
        Map<String, String> properties = new LinkedHashMap<>();
        // explicit impl rather than `type=rest`, so the catalog cannot be silently resolved
        // through a different code path by a future Iceberg version
        properties.put(CatalogProperties.CATALOG_IMPL, "org.apache.iceberg.rest.RESTCatalog");
        properties.put(CatalogProperties.URI, uri);
        properties.put(CatalogProperties.WAREHOUSE_LOCATION, warehouse);
        properties.put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.aws.s3.S3FileIO");
        properties.put("s3.endpoint", s3Endpoint);
        // MinIO has no bucket-subdomain DNS, so the bucket must stay in the path
        properties.put("s3.path-style-access", "true");
        // MinIO ignores the region but SigV4 signs it, so it has to match what the keys were minted with
        properties.put("client.region", s3Region);
        // ask Lakekeeper for scoped, short-lived S3 credentials instead of shipping static
        // keys to every TaskManager — the catalog is already the trust boundary
        properties.put("header.X-Iceberg-Access-Delegation", "vended-credentials");
        // Pin the response encoding to gzip. kafka-clients puts zstd-jni on the classpath
        // (it needs it to decompress producer batches), Iceberg's shaded HttpClient sees a
        // zstd codec available and advertises Accept-Encoding: zstd, Lakekeeper honours it,
        // and then decoding fails with "Unable to decode Content-Encoding 'zstd'". Hit live
        // 2026-08-06 — the job failed at submit before reading a single event. Setting the
        // header explicitly stops the client negotiating an encoding it cannot actually read.
        properties.put("header.Accept-Encoding", "gzip");
        if (!token.isBlank()) {
            properties.put("token", token);
        }
        return properties;
    }
}
