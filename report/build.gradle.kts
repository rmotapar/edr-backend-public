plugins {
    application
    alias(libs.plugins.shadow)
    alias(libs.plugins.jib)
}

dependencies {
    implementation(project(":common"))
    implementation(project(":spark-runtime"))
    implementation(libs.jackson.databind)
    implementation(libs.postgres)
    implementation(libs.awssdk.s3)
    compileOnly(libs.spark.sql)
    compileOnly(libs.iceberg.spark)
    testImplementation(libs.spark.sql)
}

application {
    mainClass = "com.rmtronics.edr.report.ReportJob"
}

// Jib rather than a Dockerfile: this workstation has no container runtime and no sudo,
// and Jib builds and pushes an OCI image from pure Java. The image is the official Spark
// base plus one fat jar at the path the SparkApplication's mainApplicationFile names.
val prepareImageJar by tasks.registering(Copy::class) {
    from(tasks.named("shadowJar"))
    into(layout.buildDirectory.dir("jib-jars"))
    rename { "edr-report.jar" }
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
        image = "registry.example.com/edr/edr-report"
        tags = setOf("latest")
        // credentials live in ~/.gradle/gradle.properties (mode 600, outside the repo) —
        // never in git, and never on a command line where ps would show them
        auth {
            username = providers.gradleProperty("giteaUser").orNull
            password = providers.gradleProperty("giteaToken").orNull
        }
    }
    container {
        // INHERIT keeps the Spark image's own entrypoint — spark-submit launches the
        // driver, so a Jib-generated java entrypoint would be actively wrong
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
        }
    }
}

tasks.matching { it.name.startsWith("jib") && it.name != "prepareImageJar" }.configureEach {
    dependsOn(prepareImageJar)
}
