package com.rmtronics.edr.report;

import java.util.List;
import java.util.Locale;

/**
 * Severity ordering, kept out of the rules module on purpose: {@code report} depends only
 * on {@code common}, so a change to the rule DSL cannot silently reshape a customer's
 * report. An unknown severity sorts last but is still counted and still printed — dropping
 * a detection because a new severity name appeared would be the worst possible failure
 * mode for a security product.
 */
final class Severities {

    static final List<String> ORDER = List.of("critical", "high", "medium", "low");

    static int rank(String severity) {
        int index = ORDER.indexOf(normalise(severity));
        return index < 0 ? ORDER.size() : index;
    }

    static String normalise(String severity) {
        return severity == null ? "unknown" : severity.toLowerCase(Locale.ROOT);
    }

    private Severities() {
    }
}
