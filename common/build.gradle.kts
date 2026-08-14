plugins {
    `java-library`
}

// Deliberately dependency-free: every stage depends on this, so anything added here
// lands on the Flink AND Spark classpaths and can collide with their bundled versions.
dependencies {
}
