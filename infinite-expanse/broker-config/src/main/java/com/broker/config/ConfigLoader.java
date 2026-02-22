package com.broker.config;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import org.yaml.snakeyaml.Yaml;

/**
 * Loads BrokerConfig from a YAML file, falling back to defaults.
 *
 * DESIGN DECISION: We use SnakeYAML directly instead of Spring or
 * a DI framework. This keeps the broker dependency-free and boot-fast.
 * The config is loaded ONCE at startup and passed around via constructor
 * injection (no singletons, no statics, no magic).
 */

public class ConfigLoader {
    private ConfigLoader() {
    }

    /** Load from YAML file, falling back to defaults for missing values. */
    public static BrokerConfig load(Path configFile) throws IOException {
        try (InputStream is = Files.newInputStream(configFile)) {
            Yaml yaml = new Yaml();
            Map<String, Object> raw = yaml.load(is);
            if (raw == null) {
                return ConfigDefaults.defaultConfig();
            }
            return fromMap(raw);
        }
    }

    /** Load defaults, with optional CLI overrides. */
    public static BrokerConfig loadFromArgs(String[] args) {
        BrokerConfig base = ConfigDefaults.defaultConfig();
        Path configPath = null;
        int port = base.port();

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--config" -> configPath = Path.of(args[++i]);
                case "--port" -> port = Integer.parseInt(args[++i]);
                default -> throw new IllegalArgumentException("Unknown arg: " + args[i]);
            }
        }
        if (configPath != null && Files.exists(configPath)) {
            try {
                base = load(configPath);
            } catch (IOException e) {
                System.err.println("WARN: Could not load config: " + e.getMessage());
            }
        }

        // Apply CLI overrides on top
        if (port != base.port()) {
            base = new BrokerConfig(
                    port, base.host(), base.workerThreads(),
                    base.dataDir(), base.segmentMaxBytes(), base.segmentRollMs(),
                    base.retentionBytes(), base.retentionMs(),
                    base.flushIntervalMs(), base.fsyncOnAppend(),
                    base.defaultPartitions(), base.autoCreateTopics(),
                    base.consumerSessionTimeoutMs(), base.maxPollRecords(),
                    base.maxRetries(), base.authEnabled(), base.apiKey(),
                    base.metricsEnabled(), base.metricsIntervalMs());
        }
        return base;
    }

    @SuppressWarnings("unchecked")
    private static BrokerConfig fromMap(Map<String, Object> m) {
        return new BrokerConfig(
                getInt(m, "port", ConfigDefaults.PORT),
                getString(m, "host", ConfigDefaults.HOST),
                getInt(m, "workerThreads", ConfigDefaults.WORKER_THREADS),
                getString(m, "dataDir", ConfigDefaults.DATA_DIR),
                getLong(m, "segmentMaxBytes", ConfigDefaults.SEGMENT_MAX_BYTES),
                getLong(m, "segmentRollMs", ConfigDefaults.SEGMENT_ROLL_MS),
                getLong(m, "retentionBytes", ConfigDefaults.RETENTION_BYTES),
                getLong(m, "retentionMs", ConfigDefaults.RETENTION_MS),
                getInt(m, "flushIntervalMs", ConfigDefaults.FLUSH_INTERVAL_MS),
                getBool(m, "fsyncOnAppend", ConfigDefaults.FSYNC_ON_APPEND),
                getInt(m, "defaultPartitions", ConfigDefaults.DEFAULT_PARTITIONS),
                getBool(m, "autoCreateTopics", ConfigDefaults.AUTO_CREATE_TOPICS),
                getLong(m, "consumerSessionTimeoutMs", ConfigDefaults.CONSUMER_SESSION_TIMEOUT_MS),
                getInt(m, "maxPollRecords", ConfigDefaults.MAX_POLL_RECORDS),
                getInt(m, "maxRetries", ConfigDefaults.MAX_RETRIES),
                getBool(m, "authEnabled", ConfigDefaults.AUTH_ENABLED),
                getString(m, "apiKey", ConfigDefaults.API_KEY),
                getBool(m, "metricsEnabled", ConfigDefaults.METRICS_ENABLED),
                getInt(m, "metricsIntervalMs", ConfigDefaults.METRICS_INTERVAL_MS));
    }

    // Helper methods for safe extraction with defaults
    private static int getInt(Map<String, Object> m, String key, int def) {
        Object v = m.get(key);
        return v instanceof Number n ? n.intValue() : def;
    }

    private static long getLong(Map<String, Object> m, String key, long def) {
        Object v = m.get(key);
        return v instanceof Number n ? n.longValue() : def;
    }

    private static String getString(Map<String, Object> m, String key, String def) {
        Object v = m.get(key);
        return v instanceof String s ? s : def;
    }

    private static boolean getBool(Map<String, Object> m, String key, boolean def) {
        Object v = m.get(key);
        return v instanceof Boolean b ? b : def;
    }
}
