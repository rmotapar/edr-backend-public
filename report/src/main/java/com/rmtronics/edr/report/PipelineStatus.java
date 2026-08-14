package com.rmtronics.edr.report;

/**
 * Whether the report covers the whole day. A clean report over missing data is a lie, so
 * completeness travels with the result instead of living in an operator dashboard the
 * customer cannot see.
 */
public enum PipelineStatus {
    COMPLETE,
    PARTIAL
}
