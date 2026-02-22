package com.broker.config;

/*
 * Immutable configuration record for the entire broker.
 *
 * WHY A RECORD?
 * - Records give us immutability for free (all fields are final)
 * - Auto-generated equals(), hashCode(), toString()
 * - No setters = thread-safe by default
 * - This is critical for a concurrent server — config should never
 * be mutated after startup.
 */
public record BrokerConfig(
        // ---- Server ----
        int port,
        String host,
        int workerThreads,

        // ---- Storage ----
        String dataDir,
        long segmentMaxBytes, // Max bytes per segment before roll
        long segmentRollMs, // Max age per segment before roll
        long retentionBytes, // Max total bytes per partition (-1 = unlimited)
        long retentionMs, // Max age of messages before deletion
        int flushIntervalMs, // How often to fsync
        boolean fsyncOnAppend, // fsync every write (slow but safe)

        // ---- Topics ----
        int defaultPartitions,
        boolean autoCreateTopics,

        // ---- Consumer ----
        long consumerSessionTimeoutMs,
        int maxPollRecords,
        int maxRetries,

        // ---- Auth ----
        boolean authEnabled,
        String apiKey,

        // ---- Metrics ----
        boolean metricsEnabled,
        int metricsIntervalMs) {
    /*
     * Compact constructor for validation.
     * This runs BEFORE field assignment — perfect for invariant checks.
     */
    public BrokerConfig {
        if (port < 0 || port > 65535)
            throw new IllegalArgumentException("port must be 0-65535, got: " + port);
        if (segmentMaxBytes <= 0)
            throw new IllegalArgumentException("segmentMaxBytes must be > 0");
        if (defaultPartitions <= 0)
            throw new IllegalArgumentException("defaultPartitions must be > 0");
        if (dataDir == null || dataDir.isBlank())
            throw new IllegalArgumentException("dataDir must not be blank");
    }
}