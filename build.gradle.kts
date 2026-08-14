plugins {
    java
}

// Java 21, not 25: it is what the deployed runtime images carry
// (flink:2.1.3-java21, apache/spark:4.1.3-...-java21). Compiling with --release 21
// on a newer JDK guarantees we cannot accidentally reference a newer API.
subprojects {
    apply(plugin = "java")

    repositories {
        mavenCentral()
    }

    extensions.configure<JavaPluginExtension> {
        sourceCompatibility = JavaVersion.VERSION_21
    }

    tasks.withType<JavaCompile>().configureEach {
        options.release.set(21)
        options.compilerArgs.add("-Xlint:all")
    }

    dependencies {
        add("testImplementation", rootProject.libs.junit.jupiter)
        add("testRuntimeOnly", rootProject.libs.junit.platform.launcher)
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        testLogging {
            events("passed", "skipped", "failed")
        }
    }
}

// `libs` is not visible inside the subprojects {} block without this accessor
val Project.libs: org.gradle.accessors.dm.LibrariesForLibs
    get() = extensions.getByName("libs") as org.gradle.accessors.dm.LibrariesForLibs

// S3A for the three modules that produce Spark images. It is needed for exactly one thing:
// spark.eventLog.dir = s3a://..., which is what feeds the Spark History Server. The
// official Spark image carries hadoop-client-api/runtime but no hadoop-aws, and the
// catalog reaches MinIO through Iceberg's own S3FileIO, so nothing else in this project
// has ever needed an s3a:// filesystem.
//
// The version is deliberately `hadoop` from the catalog (3.4.3) and not the 3.4.2 that
// Spark 4.1.3's parent pom declares: hadoop-client-api/runtime are already pinned at
// 3.4.3 here, and one Hadoop on the classpath is worth more than matching upstream.
//
// hadoop-aws declares software.amazon.awssdk:bundle, which is a 641 MB uber-jar. The
// modular SDK jars below cover the same surface in roughly 8 MB — the difference between
// baking them into the image and re-resolving them into a fresh /tmp/.ivy2 on every run,
// because spark.jars.packages is not cached anywhere on these pods.
//
// hadoop-common is `provided` in hadoop-aws's pom and so does not come along; the image's
// own hadoop-client-api/runtime stay the only Hadoop present, which is the point.
configure(listOf(project(":spark-runtime"), project(":detect-spark"), project(":report"))) {
    val hadoopVersion = rootProject.libs.versions.hadoop.get()
    val awssdkVersion = rootProject.libs.versions.awssdk.get()

    val s3aRuntime by configurations.creating

    dependencies {
        "s3aRuntime"("org.apache.hadoop:hadoop-aws:$hadoopVersion") {
            exclude(group = "software.amazon.awssdk", module = "bundle")
        }
        "s3aRuntime"("software.amazon.awssdk:s3:$awssdkVersion")
        "s3aRuntime"("software.amazon.awssdk:sts:$awssdkVersion")
        "s3aRuntime"("software.amazon.awssdk:apache-client:$awssdkVersion")
        // S3AFileSystem uses the transfer manager for multipart uploads; without it the
        // first write over the multipart threshold fails with NoClassDefFoundError
        "s3aRuntime"("software.amazon.awssdk:s3-transfer-manager:$awssdkVersion")
    }

    tasks.register<Copy>("prepareS3aLibs") {
        from(s3aRuntime)
        into(layout.buildDirectory.dir("jib-libs"))
    }

    tasks.matching { it.name.startsWith("jib") }.configureEach {
        dependsOn("prepareS3aLibs")
    }
}
