plugins {
    alias(libs.plugins.shadow)
    alias(libs.plugins.jib)
}

dependencies {
    implementation(project(":common"))
    // Spark is provided by the image, exactly as in detect-spark and report
    compileOnly(libs.spark.sql)
    // for EventLogCredentialsProvider only; the jar arrives at runtime via s3aRuntime
    compileOnly(libs.awssdk.auth)
    testImplementation(libs.spark.sql)
    testImplementation(libs.awssdk.auth)
    testImplementation(libs.mockito)
}

// `edr-spark-base` is the image the PySpark maintenance jobs run on. They were on stock
// apache/spark, which carries neither this module's listener nor hadoop-aws — so they
// could not write an event log at all, which is what made an image the only way to bring
// all five Spark jobs into the same observability story.
//
// detect-spark and report deliberately do NOT build FROM this image. They carry the same
// jars from the same shared `s3aRuntime` configuration in the root build, so there is no
// cross-image build ordering and each image stays independently reproducible.
val prepareImageJar by tasks.registering(Copy::class) {
    from(tasks.named("shadowJar"))
    into(layout.buildDirectory.dir("jib-jars"))
    rename { "edr-spark-runtime.jar" }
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
        image = "registry.example.com/edr/edr-spark-base"
        tags = setOf("latest")
        auth {
            username = providers.gradleProperty("giteaUser").orNull
            password = providers.gradleProperty("giteaToken").orNull
        }
    }
    container {
        // INHERIT keeps the Spark image's own entrypoint: this image is launched both by
        // spark-submit (the PySpark jobs) and by sbin/start-history-server.sh (the
        // History Server Deployment), and a Jib-generated java entrypoint would break both
        entrypoint = listOf("INHERIT")
        user = "185"
    }
    extraDirectories {
        paths {
            path {
                setFrom(layout.buildDirectory.dir("jib-jars"))
                into = "/opt/spark/jars"
            }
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
