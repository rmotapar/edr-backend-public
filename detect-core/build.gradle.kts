plugins {
    `java-library`
}

// Engine-neutral half of detection: the scan window, the ruleset compiler, the projection
// derived from it, per-sensor grouping and dedup. No Spark, no Flink, no Iceberg runtime —
// it lands on both engines' classpaths, which is the whole reason it is a module and not a
// package. Two detection jobs with two copies of the quarantine and pruning logic would
// drift, and the drift would be silent.
dependencies {
    // api, not implementation: Rule and FusedDetector appear in this module's public signatures
    api(project(":rules-engine"))
    // both runtime images carry slf4j; bundling it would ship a second copy of the API
    compileOnly(libs.slf4j.api)
    testImplementation(libs.slf4j.api)
}
