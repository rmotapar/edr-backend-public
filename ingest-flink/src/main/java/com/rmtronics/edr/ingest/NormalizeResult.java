package com.rmtronics.edr.ingest;

/**
 * The normalizer's total answer: an event we can write, or a reason we cannot. Modelled as
 * a sealed type rather than exceptions because "this record is bad" is an expected outcome
 * on a sensor fleet, not an error condition — and a switch over it cannot forget the
 * dead-letter branch.
 */
public sealed interface NormalizeResult {

    record Accepted(NormalizedEvent event) implements NormalizeResult {
    }

    /** {@code error} is written verbatim into {@code edr.dlq_events.error}, so it names the field at fault. */
    record Rejected(String error) implements NormalizeResult {
    }
}
