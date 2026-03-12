package com.broker.core.model;

import java.util.Map;

/** Metadata about a topic, persisted to disk as JSON. */
public record TopicMetadata(
        String name,
        int partitionCount,
        long createdAt,
        Map<String, String> config // per-topic overrides like custom retention
) {
    public static TopicMetadata create(String name, int partitions) {
        return new TopicMetadata(name, partitions, System.currentTimeMillis(), Map.of());
    }
}
