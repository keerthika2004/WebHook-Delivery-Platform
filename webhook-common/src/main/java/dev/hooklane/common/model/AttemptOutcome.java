package dev.hooklane.common.model;

/**
 * Outcome of an individual HTTP delivery attempt.
 */
public enum AttemptOutcome {
    SUCCEEDED,
    RETRYABLE_FAILURE,
    PERMANENT_FAILURE,
    CIRCUIT_OPEN,
    RATE_LIMITED,
    SSRF_BLOCKED
}
