plugins {
    `java-library`
}

dependencies {
    // `api`: the engine's public types (Rule, Expr) are handed to callers, and
    // detect-spark evaluates predicates itself, so RE2 must reach its classpath too.
    api(project(":common"))
    api(libs.re2j)
    implementation(libs.snakeyaml)
}
