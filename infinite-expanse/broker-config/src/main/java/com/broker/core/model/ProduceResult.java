package com.broker.core.model;

/** Returned to producers after successful append. */
public record ProduceResult(
        String topic,
        int partition,
        long offset,
        long timestamp) {
}