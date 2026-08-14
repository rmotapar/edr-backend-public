plugins {
    application
    alias(libs.plugins.shadow)
    alias(libs.plugins.jib)
}

dependencies {
    implementation(project(":common"))
    implementation(project(":rules-engine"))
    implementation(project(":detect-core"))
    implementation(project(":spark-runtime"))
    // Spark and the Iceberg runtime are supplied by the image / spark.jars.packages
    compileOnly(libs.spark.sql)
    compileOnly(libs.iceberg.spark)
    testImplementation(libs.spark.sql)
    testImplementation(libs.iceberg.spark)
    testImplementation(libs.mockito)
}

application {
    mainClass = "com.rmtronics.edr.detect.DetectionJob"
}

val prepareImageJar by tasks.registering(Copy::class) {
    from(tasks.named("shadowJar"))
    into(layout.buildDirectory.dir("jib-jars"))
    rename { "edr-detect.jar" }
}

jib {
    from {
        image = "apache/spark:4.1.3-scala2.13-java21-python3-ubuntu"
        platforms {
            platform {
                architecture = "amd64"
                os = "linux"
            }
        }
    }
    to {
        image = "registry.example.com/edr/edr-detect"
        tags = setOf("latest")
        auth {
            username = providers.gradleProperty("giteaUser").orNull
            password = providers.gradleProperty("giteaToken").orNull
        }
    }
    container {
        entrypoint = listOf("INHERIT")
        user = "185"
    }
    extraDirectories {
        paths {
            path {
                setFrom(layout.buildDirectory.dir("jib-jars"))
                into = "/opt/spark/jars"
            }
            // hadoop-aws + the modular AWS SDK, for spark.eventLog.dir = s3a://... only.
            // Resolved by the shared `s3aRuntime` configuration in the root build.
            path {
                setFrom(layout.buildDirectory.dir("jib-libs"))
                into = "/opt/spark/jars"
            }
            // NO rules here, deliberately. The ruleset used to ship inside the image so
            // that the image digest pinned it — a real pin bought with the one currency
            // requirement F7 forbids, since adding a rule then meant a build and a push.
            // Rules are published to object storage instead (bin/publish-rules.sh) and
            // fetched into /opt/rules by the driver's init container. The pin survives:
            // a run is reproducible from (ruleset_version, table snapshot), which is the
            // pairing rule_runs records and the one docs/05 of the design promises.
        }
    }
}

tasks.matching { it.name.startsWith("jib") && it.name != "prepareImageJar" }.configureEach {
    dependsOn(prepareImageJar)
}
