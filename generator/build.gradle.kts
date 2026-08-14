plugins {
    application
    alias(libs.plugins.shadow)
    alias(libs.plugins.jib)
}

dependencies {
    implementation(project(":common"))
    implementation(libs.kafka.clients)
    implementation(libs.jackson.databind)
    testImplementation(project(":rules-engine"))
}

application {
    mainClass = "com.rmtronics.edr.generator.GeneratorMain"
}

val prepareImageJar by tasks.registering(Copy::class) {
    from(tasks.named("shadowJar"))
    into(layout.buildDirectory.dir("jib-jars"))
    rename { "edr-generator.jar" }
}

jib {
    from {
        image = "eclipse-temurin:21-jre"
        platforms {
            platform {
                architecture = "amd64"
                os = "linux"
            }
        }
    }
    to {
        image = "registry.example.com/edr/edr-generator"
        tags = setOf("latest")
        auth {
            username = providers.gradleProperty("giteaUser").orNull
            password = providers.gradleProperty("giteaToken").orNull
        }
    }
    container {
        // plain JVM app, so an explicit entrypoint; Deployment args append to it
        entrypoint = listOf("java", "-jar", "/app/edr-generator.jar")
        user = "10001"
    }
    extraDirectories {
        paths {
            path {
                setFrom(layout.buildDirectory.dir("jib-jars"))
                into = "/app"
            }
        }
    }
}

tasks.matching { it.name.startsWith("jib") && it.name != "prepareImageJar" }.configureEach {
    dependsOn(prepareImageJar)
}
