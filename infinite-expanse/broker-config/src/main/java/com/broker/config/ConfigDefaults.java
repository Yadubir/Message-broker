package com.broker.config;

/**
 * Sensible defaults for all configuration values.
 * Centralizing defaults here means they're documented in one place
 * and can be referenced by both ConfigLoader and tests.
 */

public class ConfigDefaults {

    private ConfigDefaults() {
    } // Utility class, no instances

    public static final int PORT = 9090;
    public static final String HOST = "0.0.0.0";
    public static final int WORKER_THREADS = Runtime.getRuntime().availableProcessors() * 2;

    public static final String DATA_DIR = "./data";
    public static final long SEGMENT_MAX_BYTES = 1L * 1024 * 1024 * 1024; // 1 GB
    public static final long SEGMENT_ROLL_MS = 7L * 24 * 60 * 60 * 1000; // 7 days
    public static final long RETENTION_BYTES = -1L; // unlimited
    public static final long RETENTION_MS = 7L * 24 * 60 * 60 * 1000; // 7 days
    public static final int FLUSH_INTERVAL_MS = 1000;
    public static final boolean FSYNC_ON_APPEND = false;

    public static final int DEFAULT_PARTITIONS = 4;
    public static final boolean AUTO_CREATE_TOPICS = true;

    public static final long CONSUMER_SESSION_TIMEOUT_MS = 30_000;
    public static final int MAX_POLL_RECORDS = 500;
    public static final int MAX_RETRIES = 3;

    public static final boolean AUTH_ENABLED = false;
    public static final String API_KEY = null;

    public static final boolean METRICS_ENABLED = true;
    public static final int METRICS_INTERVAL_MS = 10_000;

    /** Creates a BrokerConfig with all defaults. */
    public static BrokerConfig defaultConfig() {
        return new BrokerConfig(
                PORT, HOST, WORKER_THREADS,
                DATA_DIR, SEGMENT_MAX_BYTES, SEGMENT_ROLL_MS,
                RETENTION_BYTES, RETENTION_MS, FLUSH_INTERVAL_MS, FSYNC_ON_APPEND,
                DEFAULT_PARTITIONS, AUTO_CREATE_TOPICS,
                CONSUMER_SESSION_TIMEOUT_MS, MAX_POLL_RECORDS, MAX_RETRIES,
                AUTH_ENABLED, API_KEY,
                METRICS_ENABLED, METRICS_INTERVAL_MS);
    }
}
