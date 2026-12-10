package dev.hooklane.common.model;

/**
 * Lifecycle state of a webhook delivery.
 */
public enum DeliveryStatus {
    PENDING,
    RETRYING,
    SUCCEEDED,
    DEAD
}
