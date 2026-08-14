package com.rmtronics.edr.flink;

import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.rest.RESTCatalog;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Opens the Lakekeeper REST catalog on whichever TaskManager needs it.
 *
 * <p>Written by hand rather than using {@code CatalogLoader.rest(...)} because every factory
 * method Iceberg ships takes a Hadoop {@code Configuration}, and neither this job jar nor the
 * {@code flink:2.1.3-java21} image carries hadoop-common — naming that parameter would drag
 * a filesystem stack into the build to satisfy an argument the REST catalog ignores. The
 * interface itself is two methods, so implementing it is cheaper than the dependency.
 *
 * <p>A loader, not a catalog: catalogs hold HTTP connections and cannot be serialised into a
 * job graph, so what ships to the tasks is the recipe and each task builds its own.
 */
public final class RestCatalogLoader implements CatalogLoader {

    private static final long serialVersionUID = 1L;

    private final String name;
    // concrete type on purpose: this field is Java-serialised into the job graph, and the
    // Map interface carries no such guarantee even when every implementation we use does
    private final LinkedHashMap<String, String> properties;

    public RestCatalogLoader(String name, Map<String, String> properties) {
        this.name = name;
        this.properties = new LinkedHashMap<>(properties);
    }

    @Override
    public Catalog loadCatalog() {
        RESTCatalog catalog = new RESTCatalog();
        catalog.initialize(name, properties);
        return catalog;
    }

    @Override
    public CatalogLoader clone() {
        return new RestCatalogLoader(name, properties);
    }

    @Override
    public String toString() {
        // the token is in `properties` — printing them here is how credentials end up in
        // JobManager logs and in the Flink UI's operator description
        return "RestCatalogLoader{name=" + name + ", uri=" + properties.get("uri") + "}";
    }
}
