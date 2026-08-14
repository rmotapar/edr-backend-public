package com.rmtronics.edr.report;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.net.URI;

/**
 * Writes the two report objects with the AWS SDK, from the driver, not through Spark.
 *
 * <p>This is a deliberate choice and the reason {@code hadoop-aws} is absent from the
 * dependency list: the Spark image carries no S3A filesystem, so {@code s3a://…} fails at
 * runtime with "No FileSystem for scheme". Adding hadoop-aws would drag in a whole
 * Hadoop/AWS-SDK-v1 stack and a version-alignment problem, to gain a distributed writer
 * for a workload that does not need one — the report volume is one small object per
 * customer, five customers here and a few thousand at production scale. A driver-side
 * write is simpler, has no committer semantics to get wrong, and gives a per-object
 * success/failure the completeness SLO can count. (Iceberg's own S3FileIO reaches the
 * same object store over this same SDK, so nothing about the lakehouse path is affected.)
 *
 * <p>Path-style addressing is mandatory: virtual-host style would resolve
 * {@code reports.truenas.example.com}, which does not exist.
 */
public final class ReportWriter implements AutoCloseable {

    private final S3Client s3;
    private final String bucket;

    public ReportWriter(S3Client s3, String bucket) {
        this.s3 = s3;
        this.bucket = bucket;
    }

    public static ReportWriter open(ReportOptions options, Credentials credentials) {
        S3Client client = S3Client.builder()
                .endpointOverride(URI.create(options.s3Endpoint()))
                .region(Region.of(options.s3Region()))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(credentials.s3AccessKey(), credentials.s3SecretKey())))
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
                .build();
        return new ReportWriter(client, options.bucket());
    }

    public void put(String key, byte[] body, String contentType) {
        s3.putObject(
                PutObjectRequest.builder()
                        .bucket(bucket)
                        .key(key)
                        .contentType(contentType)
                        .build(),
                RequestBody.fromBytes(body));
    }

    public void putJson(String key, byte[] body) {
        put(key, body, "application/json");
    }

    public void putMarkdown(String key, byte[] body) {
        put(key, body, "text/markdown; charset=utf-8");
    }

    @Override
    public void close() {
        s3.close();
    }
}
