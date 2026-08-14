package com.rmtronics.edr.common;

import java.util.Map;

/**
 * Applies the Iceberg REST catalog bearer token from the environment.
 *
 * <p>This exists because Spark configuration has no environment substitution — Trino has
 * {@code ${ENV:...}}, Spark has nothing — so a SparkApplication manifest cannot put the
 * token into {@code spark.sql.catalog.<name>.token} without committing it. The manifest
 * injects the ServiceAccount token as an env var and the job applies it here, before the
 * session initialises the catalog. Skipping this fails at the first catalog call with
 * "Not authorized: Missing Authorization Header", which names the symptom rather than the
 * cause, so it is worth a dedicated class.
 */
public final class CatalogToken {

    public static final String ENV_VAR = "LAKEKEEPER_TOKEN";

    /**
     * @return the config key/value to set, or an empty map when no token is present —
     *         absence is legitimate for a catalog that does not require auth
     */
    public static Map<String, String> sparkConfig(String catalogName, Map<String, String> environment) {
        String token = environment.get(ENV_VAR);
        if (token == null || token.isBlank()) {
            return Map.of();
        }
        return Map.of("spark.sql.catalog." + catalogName + ".token", token);
    }

    public static Map<String, String> sparkConfig(String catalogName) {
        return sparkConfig(catalogName, System.getenv());
    }

    private CatalogToken() {
    }
}
