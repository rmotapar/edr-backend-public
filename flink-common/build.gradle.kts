plugins {
    `java-library`
}

// What the two Flink jobs both need to reach Iceberg: the REST catalog loader and the
// catalog property map. The properties in particular are hard-won — vended credentials,
// path-style access for MinIO, and the Accept-Encoding pin that cost a live submit failure
// on 2026-08-06 — and must exist exactly once.
dependencies {
    implementation(project(":common"))
    // api: CatalogLoader is the interface RestCatalogLoader implements, so consumers name it
    api(libs.iceberg.flink)
}
