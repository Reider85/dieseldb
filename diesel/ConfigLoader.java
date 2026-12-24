package diesel;

import java.io.File;
import java.io.FileInputStream;
import java.util.Properties;

/**
 * Central, fail-safe loader for {@code config.properties}. The configuration
 * is read from the process working directory (CWD), so the root
 * {@code config.properties} is the single source of truth for every class.
 * A missing or unreadable file yields an empty {@link Properties} instance and
 * callers fall back to their defaults.
 */
public class ConfigLoader {

    private static final String EXECUTOR_MODE_VECTORIZED = "vectorized";

    public ConfigLoader() {
        // intentionally empty: configuration is loaded statically; constructor kept for compatibility.
    }

    /** Loads {@code config.properties} from the working directory. */
    static Properties load() {
        return loadProperties();
    }
    
    /** Alternative method name for compatibility */
    static Properties loadProperties() {
        Properties props = new Properties();
        File configFile = new File(ErrorMessages.CONFIG_FILE);
        if (configFile.exists()) {
            try (FileInputStream fis = new FileInputStream(configFile)) {
                props.load(fis);
            } catch (Exception ignored) {
                // Fail-safe: an empty Properties lets callers keep defaults.
            }
        }
        
        // Also check system properties (for testing)
        String syncCommit = System.getProperty(SYNCHRONOUS_COMMIT);
        if (syncCommit != null) {
            props.setProperty(SYNCHRONOUS_COMMIT, syncCommit);
        }
        
        String syncStandbyNames = System.getProperty(SYNCHRONOUS_STANDBY_NAMES);
        if (syncStandbyNames != null) {
            props.setProperty(SYNCHRONOUS_STANDBY_NAMES, syncStandbyNames);
        }
        
        return props;
    }

    static String getString(String key, String defaultValue) {
        return load().getProperty(key, defaultValue);
    }

    public static int getInt(String key, int defaultValue) {
        String raw = load().getProperty(key);
        if (raw == null) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException ignored) {
            return defaultValue;
        }
    }

    public static long getLong(String key, long defaultValue) {
        String raw = load().getProperty(key);
        if (raw == null) {
            return defaultValue;
        }
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException ignored) {
            return defaultValue;
        }
    }

    public static double getDouble(String key, double defaultValue) {
        String raw = load().getProperty(key);
        if (raw == null) {
            return defaultValue;
        }
        try {
            return Double.parseDouble(raw.trim());
        } catch (NumberFormatException ignored) {
            return defaultValue;
        }
    }

    public static boolean getBoolean(String key, boolean defaultValue) {
        String raw = load().getProperty(key);
        return raw == null ? defaultValue : Boolean.parseBoolean(raw.trim());
    }

    static final String ENABLE_CBO = "enable_cbo";
    static final boolean DEFAULT_ENABLE_CBO = true;
    private static volatile Boolean enableCboFileValue;

    private static final String MV_QUERY_REWRITE = "materialized_view.query_rewrite";
    private static final String MV_QUERY_REWRITE_ALLOW_STALE = "materialized_view.query_rewrite.allow_stale";
    private static volatile Boolean mvQueryRewriteFileValue;
    private static volatile Boolean mvQueryRewriteAllowStaleFileValue;

    public static boolean getMaterializedViewQueryRewrite() {
        String property = System.getProperty(MV_QUERY_REWRITE);
        if (property != null && !property.isBlank()) {
            return Boolean.parseBoolean(property.trim());
        }
        Boolean cached = mvQueryRewriteFileValue;
        if (cached == null) {
            cached = getBoolean(MV_QUERY_REWRITE, true);
            mvQueryRewriteFileValue = cached;
        }
        return cached;
    }

    public static boolean getMaterializedViewRewriteAllowStale() {
        String property = System.getProperty(MV_QUERY_REWRITE_ALLOW_STALE);
        if (property != null && !property.isBlank()) {
            return Boolean.parseBoolean(property.trim());
        }
        Boolean cached = mvQueryRewriteAllowStaleFileValue;
        if (cached == null) {
            cached = getBoolean(MV_QUERY_REWRITE_ALLOW_STALE, false);
            mvQueryRewriteAllowStaleFileValue = cached;
        }
        return cached;
    }

    public static boolean getEnableCbo() {
        String property = System.getProperty(ENABLE_CBO);
        if (property != null && !property.isBlank()) {
            return Boolean.parseBoolean(property.trim());
        }
        Boolean cached = enableCboFileValue;
        if (cached == null) {
            String raw = load().getProperty(ENABLE_CBO);
            cached = raw == null ? DEFAULT_ENABLE_CBO : Boolean.parseBoolean(raw.trim());
            enableCboFileValue = cached;
        }
        return cached;
    }

    // Tablespace configuration keys
    static final String TABLESPACE_DEFAULT_PATH = "tablespace.default.path";
    static final String TABLESPACE_FILE_MAX_SIZE_MB = "tablespace.file.max.size.mb";
    static final String TABLESPACE_DEFAULT_ENCRYPTION = "tablespace.default.encryption";

    // Tablespace configuration methods
    public static String getTablespaceDefaultPath(String defaultValue) {
        return getString(TABLESPACE_DEFAULT_PATH, defaultValue);
    }

    public static long getTablespaceFileMaxSizeMB(long defaultValue) {
        return getLong(TABLESPACE_FILE_MAX_SIZE_MB, defaultValue);
    }

    public static boolean getTablespaceDefaultEncryption() {
        String property = System.getProperty(TABLESPACE_DEFAULT_ENCRYPTION);
        if (property != null && !property.isBlank()) {
            return Boolean.parseBoolean(property.trim());
        }
        String raw = load().getProperty(TABLESPACE_DEFAULT_ENCRYPTION);
        return raw != null && Boolean.parseBoolean(raw.trim());
    }

    // ─── Metrics HTTP endpoint (prompt4 #45) ────────────────────────
    static final String METRICS_ENABLED = "metrics.enabled";
    static final String METRICS_PORT = "metrics.port";
    static final String METRICS_HOST = "metrics.host";
    /** Default endpoint switch: on, so {@code curl :9090/metrics} works out of the box. */
    static final boolean DEFAULT_METRICS_ENABLED = true;
    /** Default Prometheus scrape port. */
    static final int DEFAULT_METRICS_PORT = 9090;
    /** Default bind address: all interfaces, so remote Prometheus/Grafana can scrape. */
    static final String DEFAULT_METRICS_HOST = "0.0.0.0";

    /** Whether the /metrics HTTP endpoint starts with the database server. */
    static boolean getMetricsEnabled() {
        return getBoolean(METRICS_ENABLED, DEFAULT_METRICS_ENABLED);
    }

    /** The TCP port for the /metrics endpoint. */
    static int getMetricsPort() {
        return getInt(METRICS_PORT, DEFAULT_METRICS_PORT);
    }

    /** The bind address for the /metrics endpoint. */
    static String getMetricsHost() {
        return getString(METRICS_HOST, DEFAULT_METRICS_HOST);
    }

    static final String ADMIN_UI_ENABLED = "admin-ui.enabled";
    /** Opt-in: the JSON API adds schema/login routes to the metrics port. */
    static final boolean DEFAULT_ADMIN_UI_ENABLED = false;

    /** Whether the admin UI JSON API is registered on the metrics HTTP port. */
    static boolean getAdminUiEnabled() {
        return getBoolean(ADMIN_UI_ENABLED, DEFAULT_ADMIN_UI_ENABLED);
    }

    // ─── PageScrubber configuration (prompt4 #53) ──────────────────
    static final String SCRUBBER_ENABLED = "scrubber.enabled";
    static final String SCRUBBER_INTERVAL_DAYS = "scrubber.interval.days";
    /** Default true: scrubber runs by default with 7-day interval */
    static final boolean DEFAULT_SCRUBBER_ENABLED = true;
    /** Default 7: scrubber runs every 7 days */
    static final int DEFAULT_SCRUBBER_INTERVAL_DAYS = 7;
    
    // ─── Checkpoint strategy configuration (prompt4 #53) ─────────
    static final String CHECKPOINT_MODE = "checkpoint.mode";
    /** Default "fuzzy": non-blocking checkpoint mode */
    static final String DEFAULT_CHECKPOINT_MODE = "fuzzy";

    // ─── Physical streaming replication (prompt4 #58, R3-016) ────
    static final String REPLICATION_ROLE = "replication.role";
    static final String REPLICATION_UPSTREAM_HOST = "replication.upstream.host";
    static final String REPLICATION_UPSTREAM_PORT = "replication.upstream.port";
    static final String REPLICATION_PORT = "replication.port";
    /** Default "off": no replication endpoints are started. */
    static final String DEFAULT_REPLICATION_ROLE = "off";
    /** Default master host for a standby's upstream connection. */
    static final String DEFAULT_REPLICATION_UPSTREAM_HOST = "localhost";
    /** Default master replication port (standby connects here). */
    static final int DEFAULT_REPLICATION_UPSTREAM_PORT = 5433;
    /** Default port the master's WalSender listens on. */
    static final int DEFAULT_REPLICATION_PORT = 5433;

    /**
     * The replication role of this process: {@code off}, {@code master} or
     * {@code standby} (case-insensitive). An unrecognized value falls back to
     * {@link #DEFAULT_REPLICATION_ROLE} so a typo can never disable a node's
     * data service.
     */
    static String getReplicationRole() {
        String role = getString(REPLICATION_ROLE, DEFAULT_REPLICATION_ROLE);
        return role == null ? DEFAULT_REPLICATION_ROLE : role.trim().toLowerCase(java.util.Locale.ROOT);
    }

    /** Host a standby connects to (its upstream master). */
    static String getReplicationUpstreamHost() {
        return getString(REPLICATION_UPSTREAM_HOST, DEFAULT_REPLICATION_UPSTREAM_HOST);
    }

    /** Port a standby connects to (its upstream master's replication port). */
    static int getReplicationUpstreamPort() {
        return getInt(REPLICATION_UPSTREAM_PORT, DEFAULT_REPLICATION_UPSTREAM_PORT);
    }

    /** Port the master's WalSender listens on. */
    static int getReplicationPort() {
        return getInt(REPLICATION_PORT, DEFAULT_REPLICATION_PORT);
    }
    
    // ─── String literal case compatibility (prompt4 #49) ────────────
    static final String COMPAT_UPPERCASE_STRING_LITERALS = "compat.uppercase.string.literals";
    /** Default false: string literals keep their original case (SQL standard). */
    static final boolean DEFAULT_COMPAT_UPPERCASE_STRING_LITERALS = false;
    /**
     * File-based value resolved once at class load. The flag is consulted on
     * every string-literal extraction (hot path: a 100k-row INSERT calls it
     * 100k times), so re-reading config.properties per call would cost one
     * file open per literal. Tests flip the SYSTEM PROPERTY instead, which is
     * still checked on every call below.
     */
    private static final boolean COMPAT_UPPERCASE_FILE_VALUE =
            getBoolean(COMPAT_UPPERCASE_STRING_LITERALS, DEFAULT_COMPAT_UPPERCASE_STRING_LITERALS);

    /**
     * Whether string literals are uppercased at parse time (pre-#49 legacy
     * behavior). Resolution order: system property (checked per call so tests
     * can flip it) then the once-cached config.properties value then the
     * default - the sysprop-first pattern of {@code Table.resolvePersistConfig},
     * with the file read hoisted out of the per-literal hot path.
     */
    static boolean getCompatUppercaseStringLiterals() {
        String sysprop = System.getProperty(COMPAT_UPPERCASE_STRING_LITERALS);
        if (sysprop != null && !sysprop.isBlank()) {
            return Boolean.parseBoolean(sysprop.trim());
        }
        return COMPAT_UPPERCASE_FILE_VALUE;
    }
    
    // ─── PageScrubber configuration methods ────────────────────────
    /** Whether the page scrubber is enabled. */
    static boolean getScrubberEnabled() {
        return getBoolean(SCRUBBER_ENABLED, DEFAULT_SCRUBBER_ENABLED);
    }
    
    /** Scrub interval in days. */
    static int getScrubberIntervalDays() {
        return getInt(SCRUBBER_INTERVAL_DAYS, DEFAULT_SCRUBBER_INTERVAL_DAYS);
    }
    
    // ─── Checkpoint strategy configuration methods ─────────────────
    /** Checkpoint mode: "fuzzy" or "sharp". Defaults to "fuzzy". */
    static String getCheckpointMode() {
        String mode = getString(CHECKPOINT_MODE, DEFAULT_CHECKPOINT_MODE);
        return mode != null ? mode.trim() : DEFAULT_CHECKPOINT_MODE;
    }
    
    // ─── Synchronous replication configuration (prompt4 #60) ───────
    static final String SYNCHRONOUS_COMMIT = "synchronous_commit";
    static final String SYNCHRONOUS_STANDBY_NAMES = "synchronous_standby_names";
    /** Default "off": no synchronous replication. */
    static final String DEFAULT_SYNCHRONOUS_COMMIT = "off";
    /** Default empty string: no standbys configured. */
    static final String DEFAULT_SYNCHRONOUS_STANDBY_NAMES = "";
    
    /**
     * Synchronous commit mode: "off", "local", or "on".
     * Defaults to "off" for backward compatibility.
     */
    static String getSynchronousCommit() {
        String mode = getString(SYNCHRONOUS_COMMIT, DEFAULT_SYNCHRONOUS_COMMIT);
        return mode != null ? mode.trim().toLowerCase() : DEFAULT_SYNCHRONOUS_COMMIT;
    }
    
    /**
     * Comma-separated list of standby names that must acknowledge commits.
     * Defaults to empty string (no standbys).
     */
    static String getSynchronousStandbyNames() {
        return getString(SYNCHRONOUS_STANDBY_NAMES, DEFAULT_SYNCHRONOUS_STANDBY_NAMES);
    }

    // ─── Two-phase commit timeouts / failure handling (prompt4 #118) ───
    public static final String TWO_PC_PREPARE_TIMEOUT = "2pc.prepare.timeout.ms";
    public static final String TWO_PC_COMMIT_TIMEOUT = "2pc.commit.timeout.ms";
    public static final String TWO_PC_MAX_RETRIES = "2pc.max.retries";
    public static final String TWO_PC_HEURISTIC_AFTER = "2pc.heuristic.after.ms";
    public static final String TWO_PC_RETRY_BACKOFF_BASE = "2pc.retry.backoff.base.ms";
    public static final String TWO_PC_RETRY_MAX_BACKOFF = "2pc.retry.max.backoff.ms";

    public static final long DEFAULT_TWO_PC_TIMEOUT_MS = 30_000L;
    public static final int DEFAULT_TWO_PC_MAX_RETRIES = 3;
    public static final long DEFAULT_TWO_PC_HEURISTIC_AFTER_MS = 3_600_000L;
    public static final long DEFAULT_TWO_PC_RETRY_BACKOFF_BASE_MS = 10L;
    public static final long DEFAULT_TWO_PC_RETRY_MAX_BACKOFF_MS = 1_000L;

    public static long get2pcLong(String key, long defaultValue) {
        String property = System.getProperty(key);
        if (property != null && !property.isBlank()) {
            try {
                return Long.parseLong(property.trim());
            } catch (NumberFormatException ignored) {
                return defaultValue;
            }
        }
        return getLong(key, defaultValue);
    }

    // ─── Vectorized execution (prompt4 #126, R3-038) ───
    public static final String EXECUTOR_BATCH_SIZE = "executor.batch.size";
    public static final int DEFAULT_EXECUTOR_BATCH_SIZE = 1024;

    public static int getExecutorBatchSize() {
        String property = System.getProperty(EXECUTOR_BATCH_SIZE);
        if (property != null && !property.isBlank()) {
            try {
                int value = Integer.parseInt(property.trim());
                return value > 0 ? value : DEFAULT_EXECUTOR_BATCH_SIZE;
            } catch (NumberFormatException ignored) {
                return DEFAULT_EXECUTOR_BATCH_SIZE;
            }
        }
        int value = getInt(EXECUTOR_BATCH_SIZE, DEFAULT_EXECUTOR_BATCH_SIZE);
        return value > 0 ? value : DEFAULT_EXECUTOR_BATCH_SIZE;
    }

    // ─── Bulk load batching / error handling (prompt4 #157) ───
    public static final String BULK_BATCH_SIZE = "bulk.batch.size";
    public static final int DEFAULT_BULK_BATCH_SIZE = 1000;
    public static final String BULK_ON_ERROR = "bulk.on.error";
    public static final String DEFAULT_BULK_ON_ERROR = "stop";
    public static final String BULK_DISABLE_INDEXES = "bulk.disable.indexes";
    public static final boolean DEFAULT_BULK_DISABLE_INDEXES = true;
    public static final String BULK_PROGRESS_ENABLED = "bulk.progress.enabled";
    public static final boolean DEFAULT_BULK_PROGRESS_ENABLED = false;

    public static int getBulkBatchSize() {
        String property = System.getProperty(BULK_BATCH_SIZE);
        if (property != null && !property.isBlank()) {
            try {
                int value = Integer.parseInt(property.trim());
                return value > 0 ? value : DEFAULT_BULK_BATCH_SIZE;
            } catch (NumberFormatException ignored) {
                return DEFAULT_BULK_BATCH_SIZE;
            }
        }
        int value = getInt(BULK_BATCH_SIZE, DEFAULT_BULK_BATCH_SIZE);
        return value > 0 ? value : DEFAULT_BULK_BATCH_SIZE;
    }

    public static diesel.bulk.BulkLoadOptions.OnError getBulkOnError() {
        String property = System.getProperty(BULK_ON_ERROR);
        String value = property != null && !property.isBlank()
                ? property : getString(BULK_ON_ERROR, DEFAULT_BULK_ON_ERROR);
        return diesel.bulk.BulkLoadOptions.parseOnError(value);
    }

    public static boolean getBulkDisableIndexes() {
        String property = System.getProperty(BULK_DISABLE_INDEXES);
        return property != null && !property.isBlank()
                ? Boolean.parseBoolean(property.trim())
                : getBoolean(BULK_DISABLE_INDEXES, DEFAULT_BULK_DISABLE_INDEXES);
    }

    public static boolean getBulkProgressEnabled() {
        String property = System.getProperty(BULK_PROGRESS_ENABLED);
        return property != null && !property.isBlank()
                ? Boolean.parseBoolean(property.trim())
                : getBoolean(BULK_PROGRESS_ENABLED, DEFAULT_BULK_PROGRESS_ENABLED);
    }

    // ─── Vectorized SELECT operators (prompt4 #127, R3-038) ───
    public static final String EXECUTOR_VECTORIZED_ENABLED = "executor.vectorized.enabled";
    public static final boolean DEFAULT_EXECUTOR_VECTORIZED_ENABLED = false;
    private static volatile Boolean executorVectorizedEnabledFileValue;

    public static boolean getExecutorVectorizedEnabled() {
        String property = System.getProperty(EXECUTOR_VECTORIZED_ENABLED);
        if (property != null && !property.isBlank()) {
            return Boolean.parseBoolean(property.trim());
        }
        Boolean cached = executorVectorizedEnabledFileValue;
        if (cached == null) {
            cached = getBoolean(EXECUTOR_VECTORIZED_ENABLED, DEFAULT_EXECUTOR_VECTORIZED_ENABLED);
            executorVectorizedEnabledFileValue = cached;
        }
        return cached;
    }

    // ─── Vectorized aggregate execution mode (prompt4 #128, R3-038) ───
    public static final String EXECUTOR_MODE = "executor.mode";
    public static final String DEFAULT_EXECUTOR_MODE = "row";
    private static volatile String executorModeFileValue;

    /**
     * Resolves {@code executor.mode} (row|vectorized). An explicit value from a
     * system property or config.properties wins; when unset, the legacy
     * {@link #EXECUTOR_VECTORIZED_ENABLED} flag from #127 decides, preserving
     * existing deployments and tests.
     */
    public static String getExecutorMode() {
        String property = System.getProperty(EXECUTOR_MODE);
        if (property != null && !property.isBlank()) {
            return normalizeExecutorMode(property);
        }
        String legacyProperty = System.getProperty(EXECUTOR_VECTORIZED_ENABLED);
        if (legacyProperty != null && !legacyProperty.isBlank()) {
            return Boolean.parseBoolean(legacyProperty.trim()) ? EXECUTOR_MODE_VECTORIZED : DEFAULT_EXECUTOR_MODE;
        }
        String fileValue = executorModeFileValue;
        if (fileValue == null) {
            fileValue = normalizeExecutorMode(getString(EXECUTOR_MODE, ""));
            executorModeFileValue = fileValue;
        }
        if (!fileValue.isEmpty()) {
            return fileValue;
        }
        return getExecutorVectorizedEnabled() ? EXECUTOR_MODE_VECTORIZED : DEFAULT_EXECUTOR_MODE;
    }

    private static String normalizeExecutorMode(String value) {
        if (value == null) {
            return "";
        }
        String normalized = value.trim().toLowerCase(java.util.Locale.ROOT);
        return normalized.equals(EXECUTOR_MODE_VECTORIZED) ? EXECUTOR_MODE_VECTORIZED : DEFAULT_EXECUTOR_MODE;
    }

    // ─── Adaptive join runtime cardinality (prompt4 #129, R3-039) ───
    public static final String ADAPTIVE_JOIN_HASH_THRESHOLD = "adaptive.join.hash.threshold";
    public static final long DEFAULT_ADAPTIVE_JOIN_HASH_THRESHOLD = 10_000L;

    public static long getAdaptiveJoinHashThreshold() {
        String property = System.getProperty(ADAPTIVE_JOIN_HASH_THRESHOLD);
        if (property != null && !property.isBlank()) {
            try {
                long value = Long.parseLong(property.trim());
                return value > 0 ? value : DEFAULT_ADAPTIVE_JOIN_HASH_THRESHOLD;
            } catch (NumberFormatException ignored) {
                return DEFAULT_ADAPTIVE_JOIN_HASH_THRESHOLD;
            }
        }
        long value = getLong(ADAPTIVE_JOIN_HASH_THRESHOLD, DEFAULT_ADAPTIVE_JOIN_HASH_THRESHOLD);
        return value > 0 ? value : DEFAULT_ADAPTIVE_JOIN_HASH_THRESHOLD;
    }

    // ─── Parallel query scan (prompt4 #132, R3-040) ───
    public static final String PARALLEL_SCAN_ENABLED = "parallel_scan.enabled";
    public static final boolean DEFAULT_PARALLEL_SCAN_ENABLED = false;
    public static final String MAX_PARALLEL_WORKERS = "max_parallel_workers";
    public static final int DEFAULT_MAX_PARALLEL_WORKERS =
            Math.max(1, Math.min(4, Runtime.getRuntime().availableProcessors()));
    private static volatile Boolean parallelScanEnabledFileValue;

    // ─── Parallel aggregation (prompt4 #133, R3-040) ───
    public static final String PARALLEL_AGGREGATION_ENABLED = "parallel_aggregation.enabled";
    public static final boolean DEFAULT_PARALLEL_AGGREGATION_ENABLED = false;
    private static volatile Boolean parallelAggregationEnabledFileValue;

    public static boolean getParallelAggregationEnabled() {
        String property = System.getProperty(PARALLEL_AGGREGATION_ENABLED);
        if (property != null && !property.isBlank()) {
            return Boolean.parseBoolean(property.trim());
        }
        Boolean cached = parallelAggregationEnabledFileValue;
        if (cached == null) {
            cached = getBoolean(PARALLEL_AGGREGATION_ENABLED, DEFAULT_PARALLEL_AGGREGATION_ENABLED);
            parallelAggregationEnabledFileValue = cached;
        }
        return cached;
    }

    public static boolean getParallelScanEnabled() {
        String property = System.getProperty(PARALLEL_SCAN_ENABLED);
        if (property != null && !property.isBlank()) {
            return Boolean.parseBoolean(property.trim());
        }
        Boolean cached = parallelScanEnabledFileValue;
        if (cached == null) {
            cached = getBoolean(PARALLEL_SCAN_ENABLED, DEFAULT_PARALLEL_SCAN_ENABLED);
            parallelScanEnabledFileValue = cached;
        }
        return cached;
    }

    public static int getMaxParallelWorkers() {
        String property = System.getProperty(MAX_PARALLEL_WORKERS);
        if (property != null && !property.isBlank()) {
            try {
                int value = Integer.parseInt(property.trim());
                return value > 0 ? value : DEFAULT_MAX_PARALLEL_WORKERS;
            } catch (NumberFormatException ignored) {
                return DEFAULT_MAX_PARALLEL_WORKERS;
            }
        }
        int value = getInt(MAX_PARALLEL_WORKERS, DEFAULT_MAX_PARALLEL_WORKERS);
        return value > 0 ? value : DEFAULT_MAX_PARALLEL_WORKERS;
    }

    // ─── Bitmap index scan (prompt4 #136, R3-041) ───
    public static final String BITMAP_SCAN_ENABLED = "bitmap_scan.enabled";
    public static final boolean DEFAULT_BITMAP_SCAN_ENABLED = false;
    private static volatile Boolean bitmapScanEnabledFileValue;

    public static boolean getBitmapScanEnabled() {
        String property = System.getProperty(BITMAP_SCAN_ENABLED);
        if (property != null && !property.isBlank()) {
            return Boolean.parseBoolean(property.trim());
        }
        Boolean cached = bitmapScanEnabledFileValue;
        if (cached == null) {
            cached = getBoolean(BITMAP_SCAN_ENABLED, DEFAULT_BITMAP_SCAN_ENABLED);
            bitmapScanEnabledFileValue = cached;
        }
        return cached;
    }

    // ─── Visibility map fast path (prompt4 #138, R3-042) ───
    public static final String VISIBILITY_MAP_ENABLED = "visibility.map.enabled";
    public static final boolean DEFAULT_VISIBILITY_MAP_ENABLED = true;
    private static volatile Boolean visibilityMapEnabledFileValue;

    public static boolean getVisibilityMapEnabled() {
        String property = System.getProperty(VISIBILITY_MAP_ENABLED);
        if (property != null && !property.isBlank()) {
            return Boolean.parseBoolean(property.trim());
        }
        Boolean cached = visibilityMapEnabledFileValue;
        if (cached == null) {
            cached = getBoolean(VISIBILITY_MAP_ENABLED, DEFAULT_VISIBILITY_MAP_ENABLED);
            visibilityMapEnabledFileValue = cached;
        }
        return cached;
    }

    // ─── Bitmap scan CBO integration (prompt4 #137, R3-041) ───
    public static final String BITMAP_CARDINALITY_THRESHOLD = "bitmap.cardinality.threshold";
    public static final int DEFAULT_BITMAP_CARDINALITY_THRESHOLD = 100;
    public static final String BITMAP_DECODE_COST = "bitmap.decode.cost";
    public static final double DEFAULT_BITMAP_DECODE_COST = 0.01;

    public static int getBitmapCardinalityThreshold() {
        String property = System.getProperty(BITMAP_CARDINALITY_THRESHOLD);
        if (property != null && !property.isBlank()) {
            try {
                int value = Integer.parseInt(property.trim());
                return value > 0 ? value : DEFAULT_BITMAP_CARDINALITY_THRESHOLD;
            } catch (NumberFormatException ignored) {
                return DEFAULT_BITMAP_CARDINALITY_THRESHOLD;
            }
        }
        int value = getInt(BITMAP_CARDINALITY_THRESHOLD, DEFAULT_BITMAP_CARDINALITY_THRESHOLD);
        return value > 0 ? value : DEFAULT_BITMAP_CARDINALITY_THRESHOLD;
    }

    public static double getBitmapDecodeCost() {
        String property = System.getProperty(BITMAP_DECODE_COST);
        if (property != null && !property.isBlank()) {
            try {
                double value = Double.parseDouble(property.trim());
                return value >= 0 ? value : DEFAULT_BITMAP_DECODE_COST;
            } catch (NumberFormatException ignored) {
                return DEFAULT_BITMAP_DECODE_COST;
            }
        }
        double value = getDouble(BITMAP_DECODE_COST, DEFAULT_BITMAP_DECODE_COST);
        return value >= 0 ? value : DEFAULT_BITMAP_DECODE_COST;
    }

    // ─── Adaptive parallelism (prompt4 #134, R3-040) ───
    public static final String PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD =
            "parallel.adaptive.cardinality.threshold";
    public static final long DEFAULT_PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD = 100_000L;

    public static long getParallelAdaptiveCardinalityThreshold() {
        String property = System.getProperty(PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD);
        if (property != null && !property.isBlank()) {
            try {
                long value = Long.parseLong(property.trim());
                return value > 0 ? value : DEFAULT_PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD;
            } catch (NumberFormatException ignored) {
                return DEFAULT_PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD;
            }
        }
        long value = getLong(PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD,
                DEFAULT_PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD);
        return value > 0 ? value : DEFAULT_PARALLEL_ADAPTIVE_CARDINALITY_THRESHOLD;
    }

    // ─── Persistent plan feedback (prompt4 #131, R3-039) ───
    public static final String PLAN_FEEDBACK_ENABLED = "plan_feedback.enabled";
    public static final String PLAN_FEEDBACK_DECAY_DAYS = "plan_feedback.decay.days";
    public static final String PLAN_FEEDBACK_MAX_ENTRIES = "plan_feedback.max.entries";
    public static final String PLAN_FEEDBACK_MAX_FACTOR = "plan_feedback.correction.max.factor";
    public static final boolean DEFAULT_PLAN_FEEDBACK_ENABLED = true;
    public static final long DEFAULT_PLAN_FEEDBACK_DECAY_DAYS = 90L;
    public static final int DEFAULT_PLAN_FEEDBACK_MAX_ENTRIES = 500;
    public static final double DEFAULT_PLAN_FEEDBACK_MAX_FACTOR = 10.0;

    private static final class PlanFeedbackFileConfig {
        static final boolean ENABLED = getBoolean(PLAN_FEEDBACK_ENABLED, DEFAULT_PLAN_FEEDBACK_ENABLED);
        static final long DECAY_DAYS = getLong(PLAN_FEEDBACK_DECAY_DAYS, DEFAULT_PLAN_FEEDBACK_DECAY_DAYS);
        static final int MAX_ENTRIES = getInt(PLAN_FEEDBACK_MAX_ENTRIES, DEFAULT_PLAN_FEEDBACK_MAX_ENTRIES);
        static final double MAX_FACTOR = getDouble(PLAN_FEEDBACK_MAX_FACTOR, DEFAULT_PLAN_FEEDBACK_MAX_FACTOR);
    }

    public static boolean getPlanFeedbackEnabled() {
        String property = System.getProperty(PLAN_FEEDBACK_ENABLED);
        if (property != null && !property.isBlank()) {
            return Boolean.parseBoolean(property.trim());
        }
        return PlanFeedbackFileConfig.ENABLED;
    }

    public static long getPlanFeedbackDecayDays() {
        String property = System.getProperty(PLAN_FEEDBACK_DECAY_DAYS);
        if (property != null && !property.isBlank()) {
            try {
                long value = Long.parseLong(property.trim());
                return value > 0 ? value : DEFAULT_PLAN_FEEDBACK_DECAY_DAYS;
            } catch (NumberFormatException ignored) {
                return DEFAULT_PLAN_FEEDBACK_DECAY_DAYS;
            }
        }
        long value = PlanFeedbackFileConfig.DECAY_DAYS;
        return value > 0 ? value : DEFAULT_PLAN_FEEDBACK_DECAY_DAYS;
    }

    public static int getPlanFeedbackMaxEntries() {
        String property = System.getProperty(PLAN_FEEDBACK_MAX_ENTRIES);
        if (property != null && !property.isBlank()) {
            try {
                int value = Integer.parseInt(property.trim());
                return value > 0 ? value : DEFAULT_PLAN_FEEDBACK_MAX_ENTRIES;
            } catch (NumberFormatException ignored) {
                return DEFAULT_PLAN_FEEDBACK_MAX_ENTRIES;
            }
        }
        int value = PlanFeedbackFileConfig.MAX_ENTRIES;
        return value > 0 ? value : DEFAULT_PLAN_FEEDBACK_MAX_ENTRIES;
    }

    public static double getPlanFeedbackMaxFactor() {
        String property = System.getProperty(PLAN_FEEDBACK_MAX_FACTOR);
        if (property != null && !property.isBlank()) {
            try {
                double value = Double.parseDouble(property.trim());
                return value > 0 ? value : DEFAULT_PLAN_FEEDBACK_MAX_FACTOR;
            } catch (NumberFormatException ignored) {
                return DEFAULT_PLAN_FEEDBACK_MAX_FACTOR;
            }
        }
        double value = PlanFeedbackFileConfig.MAX_FACTOR;
        return value > 0 ? value : DEFAULT_PLAN_FEEDBACK_MAX_FACTOR;
    }

    // ─── Deadlock prevention policy (prompt4 #147, step 3/3 of prompt3 #111) ───
    public static final String LOCK_PREVENTION_POLICY = "lock.prevention.policy";
    public static final String DEFAULT_LOCK_PREVENTION_POLICY = "detection";
    private static volatile String lockPreventionPolicyFileValue;

    /**
     * Resolves {@code lock.prevention.policy}: wait_die | wound_wait | no_wait |
     * detection. A system property (used by tests and operators) wins over the
     * config file; an unknown value falls back to {@code detection} so a typo can
     * never silently disable deadlock handling.
     */
    public static String getLockPreventionPolicy() {
        String property = System.getProperty(LOCK_PREVENTION_POLICY);
        if (property != null && !property.isBlank()) {
            return normalizeLockPreventionPolicy(property);
        }
        String cached = lockPreventionPolicyFileValue;
        if (cached == null) {
            cached = normalizeLockPreventionPolicy(getString(LOCK_PREVENTION_POLICY, DEFAULT_LOCK_PREVENTION_POLICY));
            lockPreventionPolicyFileValue = cached;
        }
        return cached;
    }

    private static String normalizeLockPreventionPolicy(String value) {
        if (value == null) {
            return DEFAULT_LOCK_PREVENTION_POLICY;
        }
        String normalized = value.trim().toLowerCase(java.util.Locale.ROOT)
                .replace('-', '_').replace(' ', '_');
        return switch (normalized) {
            case "wait_die", "wound_wait", "no_wait", DEFAULT_LOCK_PREVENTION_POLICY -> normalized;
            default -> DEFAULT_LOCK_PREVENTION_POLICY;
        };
    }

    public static final String CONCURRENCY_MODE = "concurrency.mode";
    public static final String DEFAULT_CONCURRENCY_MODE = "platform";
    public static final String CONCURRENCY_MAX_VIRTUAL_THREADS = "concurrency.max.virtual.threads";
    public static final int DEFAULT_CONCURRENCY_MAX_VIRTUAL_THREADS = 100;
    private static volatile String concurrencyModeFileValue;

    public static String getConcurrencyMode() {
        String property = System.getProperty(CONCURRENCY_MODE);
        if (property != null && !property.isBlank()) {
            return normalizeConcurrencyMode(property);
        }
        String cached = concurrencyModeFileValue;
        if (cached == null) {
            cached = normalizeConcurrencyMode(getString(CONCURRENCY_MODE, DEFAULT_CONCURRENCY_MODE));
            concurrencyModeFileValue = cached;
        }
        return cached;
    }

    private static String normalizeConcurrencyMode(String value) {
        if (value == null) {
            return DEFAULT_CONCURRENCY_MODE;
        }
        String normalized = value.trim().toLowerCase(java.util.Locale.ROOT);
        return switch (normalized) {
            case DEFAULT_CONCURRENCY_MODE, "virtual", "hybrid" -> normalized;
            default -> DEFAULT_CONCURRENCY_MODE;
        };
    }

    public static int getConcurrencyMaxVirtualThreads() {
        String property = System.getProperty(CONCURRENCY_MAX_VIRTUAL_THREADS);
        if (property != null && !property.isBlank()) {
            try {
                int value = Integer.parseInt(property.trim());
                return value > 0 ? value : DEFAULT_CONCURRENCY_MAX_VIRTUAL_THREADS;
            } catch (NumberFormatException ignored) {
                return DEFAULT_CONCURRENCY_MAX_VIRTUAL_THREADS;
            }
        }
        return getInt(CONCURRENCY_MAX_VIRTUAL_THREADS, DEFAULT_CONCURRENCY_MAX_VIRTUAL_THREADS);
    }
}
