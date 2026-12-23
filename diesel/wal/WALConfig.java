package diesel.wal;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Properties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import diesel.ErrorMessages;

/**
 * Configuration for WAL (Write-Ahead Log) (prompt4.md step 12, R3-003 step 2/5).
 *
 * <p>Resolution order for properties:
 * <ol>
 *   <li>System property (e.g., -Ddiesel.wal.dir=...)</li>
 *   <li>config.properties file (in working directory)</li>
 *   <li>Default values (see constants)</li>
 * </ol>
 *
 * <p>Package-private: accessed via WALManager constructor.
 */
public final class WALConfig {

    private static final Logger LOGGER = LoggerFactory.getLogger(WALConfig.class);
    private static final String INVALID_VALUE_MSG = "Invalid {} '{}': must be >= {}, using default {}";
    private static final String INVALID_FORMAT_MSG = "Invalid {} format '{}': {}, using default {}";
    private static final String INVALID_OPTION_MSG = "Invalid {} '{}': {}, using default {}";
    private static final String INVALID_MAX_SEGMENT_SIZE_MSG = "maxSegmentSizeBytes must be >= ";
    private static final String INVALID_QUEUE_MAX_SIZE_MSG = "queueMaxSize must be >= ";

    /** Config key for WAL directory. */
    public static final String DIR_KEY = "wal.dir";
    /** Config key for WAL segment max size in megabytes. */
    public static final String SEGMENT_MAX_SIZE_MB_KEY = "wal.segment.max.size.mb";
    /** Config key for WAL queue max size. */
    public static final String QUEUE_MAX_SIZE_KEY = "wal.queue.max.size";
    /** Config key for WAL segment max age in milliseconds. */
    public static final String SEGMENT_MAX_AGE_MS_KEY = "wal.segment.max.age.ms";
    /** Config key for WAL archive directory. */
    public static final String ARCHIVE_DIR_KEY = "wal.archive.dir";
    /** Config key for WAL archive retention in days. */
    public static final String ARCHIVE_RETENTION_DAYS_KEY = "wal.archive.retention.days";
    /** Config key for WAL archive interval in milliseconds. */
    public static final String ARCHIVE_INTERVAL_MS_KEY = "wal.archive.interval.ms";
    /** Config key for WAL enablement. */
    public static final String ENABLED_KEY = "wal.enabled";
    /** Config key for WAL fsync policy. */
    public static final String FSYNC_POLICY_KEY = "wal.fsync.policy";
    /** Config key for group commit window in milliseconds. */
    public static final String GROUP_WINDOW_MS_KEY = "wal.groupcommit.window.ms";
    /** Config key for maximum group size. */
    public static final String GROUP_MAX_SIZE_KEY = "wal.groupcommit.max.size";
    /** Default WAL directory (relative to working directory). */
    public static final String DEFAULT_DIR = "./wal";
    /** Default segment max size in megabytes. */
    public static final int DEFAULT_SEGMENT_MAX_SIZE_MB = 64;
    /** Default queue max size. */
    public static final long DEFAULT_QUEUE_MAX_SIZE = 100_000;
    /** Default segment max age in milliseconds (5 minutes). */
    public static final long DEFAULT_SEGMENT_MAX_AGE_MS = 300_000;
    /** Default archive directory (relative to WAL directory). */
    public static final String DEFAULT_ARCHIVE_DIR = "archive";
    /** Default archive retention in days. */
    public static final int DEFAULT_ARCHIVE_RETENTION_DAYS = 7;
    /** Default archive interval in milliseconds (1 minute). */
    public static final long DEFAULT_ARCHIVE_INTERVAL_MS = 60_000;
    /** Minimum segment size in bytes (1MB). */
    public static final long MIN_SEGMENT_SIZE_BYTES = 1024 * 1024;
    /** Minimum queue max size. */
    public static final long MIN_QUEUE_MAX_SIZE = 1;
    /** Disabled value for age/retention/interval (<=0). */
    public static final long DISABLED = 0;
    /** Default fsync policy. */
    public static final FsyncPolicy DEFAULT_FSYNC_POLICY = FsyncPolicy.GROUP;
    /** Default group commit window in milliseconds. */
    public static final long DEFAULT_GROUP_WINDOW_MS = 5;
    /** Default maximum group size. */
    public static final int DEFAULT_GROUP_MAX_SIZE = 64;
    /** Default WAL enablement. */
    public static final boolean DEFAULT_ENABLED = false;
    /** Config key for recovery cache size in bytes. */
    public static final String RECOVERY_CACHE_SIZE_BYTES_KEY = "wal.recovery.cache.size.bytes";
    /** Default recovery cache size in bytes (64 MB). */
    public static final long DEFAULT_RECOVERY_CACHE_SIZE_BYTES = 64L * 1024 * 1024;

    private final Path walDir;
    private final long maxSegmentSizeBytes;
    private final long queueMaxSize;
    private final long maxSegmentAgeMs;
    private final Path archiveDir;
    private final int archiveRetentionDays;
    private final long archiveIntervalMs;
    private final boolean enabled;
    private final FsyncPolicy fsyncPolicy;
    private final long groupWindowMs;
    private final int groupMaxSize;
    private final long recoveryCacheSizeBytes;

    /**
     * Builder for creating WALConfig instances with better readability.
     */
    static class Builder {
        private Path walDir;
        private long maxSegmentSizeBytes;
        private long queueMaxSize;
        private long maxSegmentAgeMs;
        private Path archiveDir;
        private int archiveRetentionDays;
        private long archiveIntervalMs;
        private boolean enabled;
        private FsyncPolicy fsyncPolicy;
        private long groupWindowMs;
        private int groupMaxSize;
        private long recoveryCacheSizeBytes;
        
        Builder walDir(Path walDir) {
            this.walDir = walDir;
            return this;
        }
        
        Builder maxSegmentSizeBytes(long maxSegmentSizeBytes) {
            this.maxSegmentSizeBytes = maxSegmentSizeBytes;
            return this;
        }
        
        Builder queueMaxSize(long queueMaxSize) {
            this.queueMaxSize = queueMaxSize;
            return this;
        }
        
        Builder maxSegmentAgeMs(long maxSegmentAgeMs) {
            this.maxSegmentAgeMs = maxSegmentAgeMs;
            return this;
        }
        
        Builder archiveDir(Path archiveDir) {
            this.archiveDir = archiveDir;
            return this;
        }
        
        Builder archiveRetentionDays(int archiveRetentionDays) {
            this.archiveRetentionDays = archiveRetentionDays;
            return this;
        }
        
        Builder archiveIntervalMs(long archiveIntervalMs) {
            this.archiveIntervalMs = archiveIntervalMs;
            return this;
        }
        
        Builder enabled(boolean enabled) {
            this.enabled = enabled;
            return this;
        }
        
        Builder fsyncPolicy(FsyncPolicy fsyncPolicy) {
            this.fsyncPolicy = fsyncPolicy;
            return this;
        }
        
        Builder groupWindowMs(long groupWindowMs) {
            this.groupWindowMs = groupWindowMs;
            return this;
        }
        
        Builder groupMaxSize(int groupMaxSize) {
            this.groupMaxSize = groupMaxSize;
            return this;
        }
        
        Builder recoveryCacheSizeBytes(long recoveryCacheSizeBytes) {
            this.recoveryCacheSizeBytes = recoveryCacheSizeBytes;
            return this;
        }
        
        WALConfig build() {
            return new WALConfig(walDir, maxSegmentSizeBytes, queueMaxSize, maxSegmentAgeMs,
                               archiveDir, archiveRetentionDays, archiveIntervalMs,
                               enabled, fsyncPolicy, groupWindowMs, groupMaxSize, recoveryCacheSizeBytes);
        }
    }

    private WALConfig(Path walDir, long maxSegmentSizeBytes, long queueMaxSize, 
                     long maxSegmentAgeMs, Path archiveDir, int archiveRetentionDays, long archiveIntervalMs,
                     boolean enabled, FsyncPolicy fsyncPolicy, long groupWindowMs, int groupMaxSize,
                     long recoveryCacheSizeBytes) {
        this.walDir = walDir;
        this.maxSegmentSizeBytes = maxSegmentSizeBytes;
        this.queueMaxSize = queueMaxSize;
        this.maxSegmentAgeMs = maxSegmentAgeMs;
        this.archiveDir = archiveDir;
        this.archiveRetentionDays = archiveRetentionDays;
        this.archiveIntervalMs = archiveIntervalMs;
        this.enabled = enabled;
        this.fsyncPolicy = fsyncPolicy;
        this.groupWindowMs = groupWindowMs;
        this.groupMaxSize = groupMaxSize;
        this.recoveryCacheSizeBytes = recoveryCacheSizeBytes;
    }

    /**
     * Returns the WAL directory path.
     *
     * @return the WAL directory
     */
    public Path getWalDir() {
        return walDir;
    }

    /**
     * Returns the maximum segment size in bytes.
     *
     * @return max segment size in bytes
     */
    public long getMaxSegmentSizeBytes() {
        return maxSegmentSizeBytes;
    }

    /**
     * Returns the maximum queue size.
     *
     * @return max queue size
     */
    public long getQueueMaxSize() {
        return queueMaxSize;
    }

    /**
     * Returns the maximum segment age in milliseconds.
     *
     * @return max segment age in milliseconds, or DISABLED if age rotation is disabled
     */
    public long getMaxSegmentAgeMs() {
        return maxSegmentAgeMs;
    }

    /**
     * Returns the archive directory path.
     *
     * @return the archive directory
     */
    public Path getArchiveDir() {
        return archiveDir;
    }

    /**
     * Returns the archive retention period in days.
     *
     * @return retention period in days, or DISABLED if retention is disabled
     */
    public int getArchiveRetentionDays() {
        return archiveRetentionDays;
    }

    /**
     * Returns the archive interval in milliseconds.
     *
     * @return archive interval in milliseconds, or DISABLED if daemon is disabled
     */
    public long getArchiveIntervalMs() {
        return archiveIntervalMs;
    }

    /**
     * Returns whether WAL is enabled.
     *
     * @return true if WAL is enabled, false otherwise
     */
    public boolean isEnabled() {
        return enabled;
    }

    /**
     * Returns the recovery cache size in bytes.
     *
     * @return cache size in bytes
     */
    public long getRecoveryCacheSizeBytes() {
        return recoveryCacheSizeBytes;
    }

    /**
     * Returns the fsync policy.
     *
     * @return the fsync policy
     */
    public FsyncPolicy getFsyncPolicy() {
        return fsyncPolicy;
    }

    /**
     * Returns the group commit window in milliseconds.
     *
     * @return group window in milliseconds
     */
    public long getGroupWindowMs() {
        return groupWindowMs;
    }

    /**
     * Returns the maximum group size.
     *
     * @return maximum group size
     */
    public int getGroupMaxSize() {
        return groupMaxSize;
    }

    /**
     * Creates a WALConfig from system properties and config.properties.
     *
     * @return the resolved configuration
     */
    public static WALConfig fromConfig() {
        Path walDir = Paths.get(resolveProperty(DIR_KEY, DEFAULT_DIR)).toAbsolutePath().normalize();
        long sizeBytes = resolveLong(SEGMENT_MAX_SIZE_MB_KEY, DEFAULT_SEGMENT_MAX_SIZE_MB, 1) * 1024L * 1024L;
        long queueSize = resolveLong(QUEUE_MAX_SIZE_KEY, DEFAULT_QUEUE_MAX_SIZE, MIN_QUEUE_MAX_SIZE);
        long ageMs = resolveLong(SEGMENT_MAX_AGE_MS_KEY, DEFAULT_SEGMENT_MAX_AGE_MS, DISABLED);
        Path resolvedArchiveDir = walDir.resolve(resolveProperty(ARCHIVE_DIR_KEY, DEFAULT_ARCHIVE_DIR))
                .toAbsolutePath().normalize();
        int retentionDays = resolveInt(ARCHIVE_RETENTION_DAYS_KEY, DEFAULT_ARCHIVE_RETENTION_DAYS, (int) DISABLED);
        long intervalMs = resolveLong(ARCHIVE_INTERVAL_MS_KEY, DEFAULT_ARCHIVE_INTERVAL_MS, DISABLED);
        FsyncPolicy policy = resolveFsyncPolicy();
        long windowMs = resolveLong(GROUP_WINDOW_MS_KEY, DEFAULT_GROUP_WINDOW_MS, 1);
        int groupSize = resolveInt(GROUP_MAX_SIZE_KEY, DEFAULT_GROUP_MAX_SIZE, 1);
        boolean enabled = resolveEnabled();
        long cacheSizeBytes = resolveLong(RECOVERY_CACHE_SIZE_BYTES_KEY, DEFAULT_RECOVERY_CACHE_SIZE_BYTES, 0);

        return new Builder()
                .walDir(walDir)
                .maxSegmentSizeBytes(sizeBytes)
                .queueMaxSize(queueSize)
                .maxSegmentAgeMs(ageMs)
                .archiveDir(resolvedArchiveDir)
                .archiveRetentionDays(retentionDays)
                .archiveIntervalMs(intervalMs)
                .enabled(enabled)
                .fsyncPolicy(policy)
                .groupWindowMs(windowMs)
                .groupMaxSize(groupSize)
                .recoveryCacheSizeBytes(cacheSizeBytes)
                .build();
    }

    private static String resolveProperty(String key, String defaultValue) {
        String value = System.getProperty(key);
        return value != null ? value : loadRootProps().getProperty(key, defaultValue);
    }

    private static long resolveLong(String key, long defaultValue, long minValue) {
        String raw = resolveProperty(key, String.valueOf(defaultValue));
        try {
            long value = Long.parseLong(raw.trim());
            if (value >= minValue) {
                return value;
            }
            LOGGER.warn(INVALID_VALUE_MSG, key, raw, minValue, defaultValue);
        } catch (NumberFormatException e) {
            LOGGER.warn(INVALID_FORMAT_MSG, key, raw, e.getMessage(), defaultValue);
        }
        return defaultValue;
    }

    private static int resolveInt(String key, int defaultValue, int minValue) {
        String raw = resolveProperty(key, String.valueOf(defaultValue));
        try {
            int value = Integer.parseInt(raw.trim());
            if (value >= minValue) {
                return value;
            }
            LOGGER.warn(INVALID_VALUE_MSG, key, raw, minValue, defaultValue);
        } catch (NumberFormatException e) {
            LOGGER.warn(INVALID_FORMAT_MSG, key, raw, e.getMessage(), defaultValue);
        }
        return defaultValue;
    }

    private static FsyncPolicy resolveFsyncPolicy() {
        String raw = resolveProperty(FSYNC_POLICY_KEY, DEFAULT_FSYNC_POLICY.name());
        try {
            return FsyncPolicy.valueOf(raw.toUpperCase());
        } catch (IllegalArgumentException e) {
            LOGGER.warn(INVALID_OPTION_MSG, FSYNC_POLICY_KEY, raw, e.getMessage(), DEFAULT_FSYNC_POLICY);
            return DEFAULT_FSYNC_POLICY;
        }
    }

    private static boolean resolveEnabled() {
        String raw = resolveProperty(ENABLED_KEY, String.valueOf(DEFAULT_ENABLED));
        try {
            return Boolean.parseBoolean(raw.trim());
        } catch (Exception e) {
            LOGGER.warn(INVALID_OPTION_MSG, ENABLED_KEY, raw, e.getMessage(), DEFAULT_ENABLED);
            return DEFAULT_ENABLED;
        }
    }

    /**
     * Creates a WALConfig with explicit values (for tests).
     *
     * @param walDir WAL directory
     * @param maxSegmentSizeBytes max segment size in bytes
     * @return the configuration
     */
    public static WALConfig of(Path walDir, long maxSegmentSizeBytes) {
        if (maxSegmentSizeBytes < MIN_SEGMENT_SIZE_BYTES) {
            throw new IllegalArgumentException(INVALID_MAX_SEGMENT_SIZE_MSG + MIN_SEGMENT_SIZE_BYTES);
        }
        return new Builder()
                .walDir(walDir)
                .maxSegmentSizeBytes(maxSegmentSizeBytes)
                .queueMaxSize(DEFAULT_QUEUE_MAX_SIZE)
                .maxSegmentAgeMs(DEFAULT_SEGMENT_MAX_AGE_MS)
                .archiveDir(walDir.resolve(DEFAULT_ARCHIVE_DIR))
                .archiveRetentionDays(DEFAULT_ARCHIVE_RETENTION_DAYS)
                .archiveIntervalMs(DEFAULT_ARCHIVE_INTERVAL_MS)
                .enabled(DEFAULT_ENABLED)
                .fsyncPolicy(DEFAULT_FSYNC_POLICY)
                .groupWindowMs(DEFAULT_GROUP_WINDOW_MS)
                .groupMaxSize(DEFAULT_GROUP_MAX_SIZE)
                .recoveryCacheSizeBytes(DEFAULT_RECOVERY_CACHE_SIZE_BYTES)
                .build();
    }

    /**
     * Creates a WALConfig with explicit values (for tests).
     *
     * @param walDir WAL directory
     * @param maxSegmentSizeBytes max segment size in bytes
     * @param queueMaxSize max queue size
     * @return the configuration
     */
    public static WALConfig of(Path walDir, long maxSegmentSizeBytes, long queueMaxSize) {
        if (maxSegmentSizeBytes < MIN_SEGMENT_SIZE_BYTES) {
            throw new IllegalArgumentException(INVALID_MAX_SEGMENT_SIZE_MSG + MIN_SEGMENT_SIZE_BYTES);
        }
        if (queueMaxSize < MIN_QUEUE_MAX_SIZE) {
            throw new IllegalArgumentException(INVALID_QUEUE_MAX_SIZE_MSG + MIN_QUEUE_MAX_SIZE);
        }
return new Builder()
                .walDir(walDir)
                .maxSegmentSizeBytes(maxSegmentSizeBytes)
                .queueMaxSize(queueMaxSize)
                .maxSegmentAgeMs(DEFAULT_SEGMENT_MAX_AGE_MS)
                .archiveDir(walDir.resolve(DEFAULT_ARCHIVE_DIR))
                .archiveRetentionDays(DEFAULT_ARCHIVE_RETENTION_DAYS)
                .archiveIntervalMs(DEFAULT_ARCHIVE_INTERVAL_MS)
                .enabled(DEFAULT_ENABLED)
                .fsyncPolicy(DEFAULT_FSYNC_POLICY)
                .groupWindowMs(DEFAULT_GROUP_WINDOW_MS)
                .groupMaxSize(DEFAULT_GROUP_MAX_SIZE)
                .recoveryCacheSizeBytes(DEFAULT_RECOVERY_CACHE_SIZE_BYTES)
                .build();
    }

    /**
     * Creates a WALConfig with explicit values (for tests).
     *
     * @param walDir WAL directory
     * @param maxSegmentSizeBytes max segment size in bytes
     * @param queueMaxSize max queue size
     * @param maxSegmentAgeMs max segment age in milliseconds (DISABLED to disable)
     * @param archiveDir archive directory
     * @param archiveRetentionDays archive retention in days (DISABLED to disable)
     * @param archiveIntervalMs archive interval in milliseconds (DISABLED to disable daemon)
     * @return the configuration
     */
    public static WALConfig of(Path walDir, long maxSegmentSizeBytes, long queueMaxSize,
                               long maxSegmentAgeMs, Path archiveDir, int archiveRetentionDays, long archiveIntervalMs) {
        if (maxSegmentSizeBytes < MIN_SEGMENT_SIZE_BYTES) {
            throw new IllegalArgumentException(INVALID_MAX_SEGMENT_SIZE_MSG + MIN_SEGMENT_SIZE_BYTES);
        }
        if (queueMaxSize < MIN_QUEUE_MAX_SIZE) {
            throw new IllegalArgumentException(INVALID_QUEUE_MAX_SIZE_MSG + MIN_QUEUE_MAX_SIZE);
        }
return new Builder()
                .walDir(walDir)
                .maxSegmentSizeBytes(maxSegmentSizeBytes)
                .queueMaxSize(queueMaxSize)
                .maxSegmentAgeMs(maxSegmentAgeMs)
                .archiveDir(archiveDir)
                .archiveRetentionDays(archiveRetentionDays)
                .archiveIntervalMs(archiveIntervalMs)
                .enabled(DEFAULT_ENABLED)
                .fsyncPolicy(DEFAULT_FSYNC_POLICY)
                .groupWindowMs(DEFAULT_GROUP_WINDOW_MS)
                .groupMaxSize(DEFAULT_GROUP_MAX_SIZE)
                .recoveryCacheSizeBytes(DEFAULT_RECOVERY_CACHE_SIZE_BYTES)
                .build();
    }

    /**
     * Creates a WALConfig with explicit values (for tests).
     *
     * @param walDir WAL directory
     * @param maxSegmentSizeBytes max segment size in bytes
     * @param queueMaxSize max queue size
     * @param maxSegmentAgeMs max segment age in milliseconds (DISABLED to disable)
     * @param archiveDir archive directory
     * @param archiveRetentionDays archive retention in days (DISABLED to disable)
     * @param archiveIntervalMs archive interval in milliseconds (DISABLED to disable daemon)
     * @param enabled whether WAL is enabled
     * @param fsyncPolicy the fsync policy
     * @param groupWindowMs group commit window in milliseconds
     * @param groupMaxSize maximum group size
     * @return the configuration
     */
    public static WALConfig of(Path walDir, long maxSegmentSizeBytes, long queueMaxSize,
                               long maxSegmentAgeMs, Path archiveDir, int archiveRetentionDays, long archiveIntervalMs,
                               boolean enabled, FsyncPolicy fsyncPolicy, long groupWindowMs, int groupMaxSize) {
        if (maxSegmentSizeBytes < MIN_SEGMENT_SIZE_BYTES) {
            throw new IllegalArgumentException(INVALID_MAX_SEGMENT_SIZE_MSG + MIN_SEGMENT_SIZE_BYTES);
        }
        if (queueMaxSize < MIN_QUEUE_MAX_SIZE) {
            throw new IllegalArgumentException(INVALID_QUEUE_MAX_SIZE_MSG + MIN_QUEUE_MAX_SIZE);
        }
return new Builder()
                .walDir(walDir)
                .maxSegmentSizeBytes(maxSegmentSizeBytes)
                .queueMaxSize(queueMaxSize)
                .maxSegmentAgeMs(maxSegmentAgeMs)
                .archiveDir(archiveDir)
                .archiveRetentionDays(archiveRetentionDays)
                .archiveIntervalMs(archiveIntervalMs)
                .enabled(enabled)
                .fsyncPolicy(fsyncPolicy)
                .groupWindowMs(groupWindowMs)
                .groupMaxSize(groupMaxSize)
                .recoveryCacheSizeBytes(DEFAULT_RECOVERY_CACHE_SIZE_BYTES)
                .build();
    }

    /**
     * Creates a WALConfig with explicit values (for tests).
     *
     * @param walDir WAL directory
     * @param maxSegmentSizeBytes max segment size in bytes
     * @param queueMaxSize max queue size
     * @param maxSegmentAgeMs max segment age in milliseconds (DISABLED to disable)
     * @param archiveDir archive directory
     * @param archiveRetentionDays archive retention in days (DISABLED to disable)
     * @param archiveIntervalMs archive interval in milliseconds (DISABLED to disable daemon)
     * @param enabled whether WAL is enabled
     * @param fsyncPolicy the fsync policy
     * @param groupWindowMs group commit window in milliseconds
     * @param groupMaxSize maximum group size
     * @param recoveryCacheSizeBytes recovery cache size in bytes (0 to disable)
     * @return the configuration
     */
    public static WALConfig of(Path walDir, long maxSegmentSizeBytes, long queueMaxSize,
                               long maxSegmentAgeMs, Path archiveDir, int archiveRetentionDays, long archiveIntervalMs,
                               boolean enabled, FsyncPolicy fsyncPolicy, long groupWindowMs, int groupMaxSize,
                               long recoveryCacheSizeBytes) {
        if (maxSegmentSizeBytes < MIN_SEGMENT_SIZE_BYTES) {
            throw new IllegalArgumentException(INVALID_MAX_SEGMENT_SIZE_MSG + MIN_SEGMENT_SIZE_BYTES);
        }
        if (queueMaxSize < MIN_QUEUE_MAX_SIZE) {
            throw new IllegalArgumentException(INVALID_QUEUE_MAX_SIZE_MSG + MIN_QUEUE_MAX_SIZE);
        }
        if (recoveryCacheSizeBytes < 0) {
            throw new IllegalArgumentException("recoveryCacheSizeBytes must be >= 0");
        }
return new Builder()
                .walDir(walDir)
                .maxSegmentSizeBytes(maxSegmentSizeBytes)
                .queueMaxSize(queueMaxSize)
                .maxSegmentAgeMs(maxSegmentAgeMs)
                .archiveDir(archiveDir)
                .archiveRetentionDays(archiveRetentionDays)
                .archiveIntervalMs(archiveIntervalMs)
                .enabled(enabled)
                .fsyncPolicy(fsyncPolicy)
                .groupWindowMs(groupWindowMs)
                .groupMaxSize(groupMaxSize)
                .recoveryCacheSizeBytes(recoveryCacheSizeBytes)
                .build();
    }

    /**
     * Loads root properties from config.properties (same pattern as PageConfig).
     * Package-private: shared with other config classes.
     */
    static Properties loadRootProps() {
        Properties props = new Properties();
        try {
            java.io.File configFile = new File(diesel.ErrorMessages.CONFIG_FILE);
            if (configFile.exists()) {
                try (java.io.FileInputStream fis = new FileInputStream(configFile)) {
                    props.load(fis);
                }
            }
        } catch (IOException ignored) {
            LOGGER.debug("Config error, using defaults: {}", ignored.getMessage());
        }
        return props;
    }
}