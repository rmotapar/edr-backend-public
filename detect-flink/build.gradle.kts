plugins {
    application
    alias(libs.plugins.shadow)
    alias(libs.plugins.jib)
}

dependencies {
    implementation(project(":common"))
    implementation(project(":rules-engine"))
    implementation(project(":detect-core"))
    implementation(project(":flink-common"))
    // the streaming twin reads the same wire format ingest does — EventNormalizer is the
    // shared judgement, reused rather than re-implemented, at the cost of coupling two
    // deployable modules. Accepted for the prototype; extracting a shared parse module is
    // the production shape.
    implementation(project(":ingest-flink"))
    implementation(libs.flink.connector.kafka)
    // provided by the flink:2.1.3-java21 image — must NOT be shadowed in, or the job ships a
    // second copy of Flink's own classes and fails with linkage errors
    compileOnly(libs.flink.streaming)
    compileOnly(libs.flink.clients)
    // also image-provided (/opt/flink/lib): IcebergSource and IcebergSink are typed on
    // org.apache.flink.table.data.RowData, which is only reachable through flink-table-runtime
    compileOnly(libs.flink.table.runtime)
    // genuinely absent from the base image, so these DO belong in the job jar
    implementation(libs.iceberg.flink)
    implementation(libs.iceberg.aws.bundle)
    implementation(libs.hadoop.client.api)
    implementation(libs.hadoop.client.runtime)
    testImplementation(libs.flink.streaming)
    testImplementation(libs.flink.clients)
    testImplementation(libs.flink.table.runtime)
    testImplementation(libs.flink.test.utils)
}

application {
    mainClass = "com.rmtronics.edr.detect.flink.DetectionJob"
}

// The Hadoop uber-jars push the archive past the 65,535-entry ZIP limit
tasks.shadowJar {
    isZip64 = true
}

val prepareImageJar by tasks.registering(Copy::class) {
    from(tasks.named("shadowJar"))
    into(layout.buildDirectory.dir("jib-jars"))
    rename { "edr-detect-flink.jar" }
}

jib {
    from {
        image = "flink:2.1.3-java21"
        platforms {
            platform {
                architecture = "amd64"
                os = "linux"
            }
        }
    }
    to {
        image = "registry.example.com/edr/edr-detect-flink"
        tags = setOf("latest")
        auth {
            username = providers.gradleProperty("giteaUser").orNull
            password = providers.gradleProperty("giteaToken").orNull
        }
    }
    container {
        // the operator drives the image through Flink's own docker-entrypoint.sh
        entrypoint = listOf("INHERIT")
        user = "9999"
    }
    extraDirectories {
        paths {
            path {
                setFrom(layout.buildDirectory.dir("jib-jars"))
                into = "/opt/flink/usrlib"
            }
            // NO rules here, deliberately. The ruleset used to ship inside the image so
            // that the image digest pinned it — a real pin bought with the one currency
            // requirement F7 forbids, since adding a rule then meant a build and a push.
            // Rules are published to object storage instead (bin/publish-rules.sh) and
            // fetched into /opt/rules by the JobManager's init container. The pin
            // survives: a run is reproducible from (ruleset_version, table snapshot).
        }
    }
}

tasks.matching { it.name.startsWith("jib") && it.name != "prepareImageJar" }.configureEach {
    dependsOn(prepareImageJar)
}
