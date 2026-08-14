package com.rmtronics.edr.common;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CatalogTokenTest {

    @Test
    void appliesTokenUnderTheCatalogName() {
        assertEquals(
                Map.of("spark.sql.catalog.lakehouse.token", "abc123"),
                CatalogToken.sparkConfig("lakehouse", Map.of(CatalogToken.ENV_VAR, "abc123")));
    }

    @Test
    void namesTheCatalogItWasGiven() {
        assertEquals(
                Map.of("spark.sql.catalog.edr_dr.token", "t"),
                CatalogToken.sparkConfig("edr_dr", Map.of(CatalogToken.ENV_VAR, "t")));
    }

    @Test
    void absentTokenSetsNothing() {
        // a catalog that needs no auth must not get an empty bearer header
        assertEquals(Map.of(), CatalogToken.sparkConfig("lakehouse", Map.of()));
    }

    @Test
    void blankTokenSetsNothing() {
        assertEquals(Map.of(), CatalogToken.sparkConfig("lakehouse", Map.of(CatalogToken.ENV_VAR, "   ")));
    }
}
