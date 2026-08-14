plugins {
    application
    alias(libs.plugins.shadow)
    alias(libs.plugins.jib)
}

dependencies {
    implementation(project(":common"))
    implementation(project(":flink-common"))
    // provided by the flink:2.1.3-java21 image — must NOT be shadowed in, or the job
    // ships a second copy of Flink's own classes and fails with linkage errors
    compileOnly(libs.flink.streaming)
    compileOnly(libs.flink.clients)
    // also image-provided (/opt/flink/lib), and not optional: IcebergSink is typed on
    // org.apache.flink.table.data.RowData, which lives in flink-table-common — reachable
    // only through flink-table-runtime. Without it this module cannot name the sink's
    // element type at all.
    compileOnly(libs.flink.table.runtime)
    // genuinely absent from the base image, so these DO belong in the job jar
    implementation(libs.flink.connector.kafka)
    implementation(libs.iceberg.flink)
    implementation(libs.iceberg.aws.bundle)
    implementation(libs.hadoop.client.api)
    implementation(libs.hadoop.client.runtime)
    implementation(libs.jackson.databind)
    testImplementation(libs.flink.streaming)
    testImplementation(libs.flink.clients)
    testImplementation(libs.flink.table.runtime)
}

application {
    mainClass = "com.rmtronics.edr.ingest.IngestJob"
}

// The Hadoop uber-jars push the archive past the 65,535-entry ZIP limit
tasks.shadowJar {
    isZip64 = true
}

val prepareImageJar by tasks.registering(Copy::class) {
    from(tasks.named("shadowJar"))
    into(layout.buildDirectory.dir("jib-jars"))
    rename { "ingest.jar" }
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
        image = "registry.example.com/edr/edr-ingest"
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
                // matches job.jarURI in components/flink/ingest-job.yaml
                into = "/opt/flink/usrlib"
            }
        }
    }
}

tasks.matching { it.name.startsWith("jib") && it.name != "prepareImageJar" }.configureEach {
    dependsOn(prepareImageJar)
}
