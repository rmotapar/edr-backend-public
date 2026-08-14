package com.rmtronics.edr.ingest;

import java.time.Instant;
import java.util.Map;

/**
 * One validated event, flattened to exactly the columns of {@code edr.events}. Deliberately
 * free of Flink types: this is the shape the normalizer produces and the shape the unit
 * tests assert on, so the interesting logic is testable without a cluster and the only
 * Flink-aware code left is a positional copy into {@code RowData}.
 *
 * <p>{@code extras} carries every JSON field the typed schema does not name — see
 * {@link EventNormalizer}.
 */
public record NormalizedEvent(
        String customerId,
        String eventUniqueId,
        String eventName,
        String eventClass,
        Instant eventTimestamp,
        String sensorId,
        String sensorVersion,
        Long processId,
        Instant processStartTime,
        Long parentProcessId,
        String executableFileName,
        String commandLine,
        String targetFile,
        String sourceIpV4,
        Integer sourcePort,
        String destinationIpV4,
        Integer destinationPort,
        Map<String, String> extras,
        Instant ingestedAt) {

    public NormalizedEvent {
        // never null, so `extras['whatever']` is a safe expression on every row rather
        // than a null-map trap in half the query engines that read this table
        extras = extras == null ? Map.of() : Map.copyOf(extras);
    }
}
