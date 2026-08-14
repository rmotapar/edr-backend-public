package com.rmtronics.edr.common;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;

/**
 * The assignment's examples use ISO-8601 with a basic-format offset ("+0000"), which
 * {@link Instant#parse} rejects — it wants "Z" or "+00:00". Real sensor fleets emit
 * both, so parsing accepts either and normalises to UTC. Getting this wrong shows up as
 * a 100% dead-letter rate, so it is worth the twelve lines.
 */
public final class Timestamps {

    private static final DateTimeFormatter FLEXIBLE = new DateTimeFormatterBuilder()
            .appendPattern("yyyy-MM-dd'T'HH:mm:ss")
            .optionalStart().appendFraction(java.time.temporal.ChronoField.NANO_OF_SECOND, 1, 9, true).optionalEnd()
            .optionalStart().appendOffset("+HH:MM", "Z").optionalEnd()
            .optionalStart().appendOffset("+HHMM", "Z").optionalEnd()
            .toFormatter();

    public static Instant parse(String text) {
        try {
            return OffsetDateTime.parse(text, FLEXIBLE).toInstant();
        } catch (DateTimeParseException e) {
            return Instant.parse(text);
        }
    }

    /** Canonical form written back out: always UTC, always "Z". */
    public static String format(Instant instant) {
        return DateTimeFormatter.ISO_INSTANT.format(instant);
    }

    private Timestamps() {
    }
}
