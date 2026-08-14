package com.rmtronics.edr.report;

import java.time.LocalDate;

/**
 * Key layout for the report objects:
 * {@code {prefix}/report_date=YYYY-MM-DD/customer_id={id}/report.json}.
 *
 * <p>Hive-style {@code key=value} directories are not decoration. They make the object
 * store queryable by the same predicates the lakehouse uses, they make a per-customer
 * bucket policy a plain prefix match — which is how tenancy isolation gets enforced at
 * the storage layer rather than in application code — and they make a whole day's
 * reports one lifecycle-rule prefix.
 *
 * <p>The key is a pure function of (date, customer): a re-run overwrites the same object
 * instead of accumulating {@code report-2.json}, so the address of "yesterday's report
 * for customer X" never changes. Immutability is the object store's job (versioning +
 * object lock), not a job that invents unique names.
 */
public final class ObjectKeys {

    public static final String JSON_FILE = "report.json";
    public static final String MARKDOWN_FILE = "report.md";

    public static String forCustomer(String prefix, LocalDate reportDate, String customerId, String file) {
        String base = trim(prefix);
        String path = "report_date=" + reportDate + "/customer_id=" + customerId + "/" + file;
        return base.isEmpty() ? path : base + "/" + path;
    }

    public static String json(String prefix, LocalDate reportDate, String customerId) {
        return forCustomer(prefix, reportDate, customerId, JSON_FILE);
    }

    public static String markdown(String prefix, LocalDate reportDate, String customerId) {
        return forCustomer(prefix, reportDate, customerId, MARKDOWN_FILE);
    }

    /** A stray leading or trailing slash in a flag would create an empty path segment. */
    private static String trim(String prefix) {
        String trimmed = prefix == null ? "" : prefix.trim();
        while (trimmed.startsWith("/")) {
            trimmed = trimmed.substring(1);
        }
        while (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        return trimmed;
    }

    private ObjectKeys() {
    }
}
