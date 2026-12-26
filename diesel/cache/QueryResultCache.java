package diesel.cache;

import diesel.ConfigLoader;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * In-memory LRU cache of SELECT query results with TTL-based expiry
 * (prompt4 #154, roadmap3 prompt 120).
 *
 * <p>The cache is keyed by {@link CacheKey} (normalized SQL plus the ordered
 * literal values) and stores a defensive copy of the result rows. Entries
 * remember the tables their statement references so
 * {@link #invalidateTable(String)} can drop exactly the affected results after
 * DML; {@link #invalidateAll()} drops everything on DDL/ANALYZE/VACUUM and
 * {@code FLUSH CACHE}. A lookup also misses once an entry's TTL has elapsed.
 *
 * <p>Configuration is resolved once when the cache is constructed (sysprop
 * first, then {@code config.properties}, then the built-in default), matching
 * the repo's sysprop-first convention:
 * <ul>
 *   <li>{@code cache.enabled} - default {@code true}</li>
 *   <li>{@code cache.size} - LRU capacity, default {@code 256}</li>
 *   <li>{@code cache.ttl.seconds} - entry lifetime, default {@code 60}</li>
 * </ul>
 *
 * <p>All mutating and query operations are synchronized; the cache is bounded
 * by {@code cache.size} through an access-ordered {@link LinkedHashMap} with
 * {@code removeEldestEntry}, mirroring {@code diesel.optimizer.PlanCache}.
 */
public final class QueryResultCache {

    public static final String ENABLED_KEY = "cache.enabled";
    public static final String SIZE_KEY = "cache.size";
    public static final String TTL_SECONDS_KEY = "cache.ttl.seconds";
    public static final boolean DEFAULT_ENABLED = true;
    public static final int DEFAULT_SIZE = 256;
    public static final long DEFAULT_TTL_SECONDS = 60L;

    private final boolean enabled;
    private final int maxSize;
    private final long ttlSeconds;
    private final long ttlNanos;
    private final LinkedHashMap<CacheKey, CachedResult> entries;
    private long mutationVersion;
    private long hitCount;
    private long missCount;
    private long evictionCount;

    public QueryResultCache() {
        this(resolveEnabled(), resolveSize(), resolveTtlSeconds());
    }

    public QueryResultCache(boolean enabled, int maxSize, long ttlSeconds) {
        this.enabled = enabled;
        this.maxSize = Math.max(1, maxSize);
        this.ttlSeconds = Math.max(0L, ttlSeconds);
        this.ttlNanos = this.ttlSeconds * 1_000_000_000L;
        this.entries = new LinkedHashMap<>(this.maxSize * 4 / 3 + 1, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<CacheKey, CachedResult> eldest) {
                boolean evict = size() > QueryResultCache.this.maxSize;
                if (evict) {
                    evictionCount++;
                }
                return evict;
            }
        };
    }

    public boolean isEnabled() {
        return enabled;
    }

    public int getMaxSize() {
        return maxSize;
    }

    public long getTtlSeconds() {
        return ttlSeconds;
    }

    /**
     * Looks up a cached result, distinguishing a miss from a cached empty
     * result set. A missing, expired or disabled entry yields
     * {@link Optional#empty()} (and increments the miss counter); a live entry
     * yields a defensive copy of the cached rows.
     */
    public synchronized Optional<List<Map<String, Object>>> lookup(CacheKey key) {
        if (!enabled || key == null) {
            return Optional.empty();
        }
        CachedResult entry = entries.get(key);
        if (entry == null) {
            missCount++;
            return Optional.empty();
        }
        if (entry.isExpired(System.nanoTime())) {
            entries.remove(key);
            missCount++;
            return Optional.empty();
        }
        hitCount++;
        return Optional.of(entry.copyRows());
    }

    /**
     * Looks up a cached result. A missing, expired or disabled entry is a miss
     * and returns an empty list; a live entry is a hit and returns a defensive
     * copy of the cached rows. Use {@link #lookup(CacheKey)} when a cached
     * empty result must be distinguished from a miss.
     */
    public synchronized List<Map<String, Object>> get(CacheKey key) {
        return lookup(key).orElseGet(Collections::emptyList);
    }

    /**
     * Stores a freshly executed result under {@code key}, copying the rows and
     * recording the TTL deadline relative to now.
     */
    public synchronized void put(CacheKey key, List<Map<String, Object>> rows, Set<String> tables) {
        putUnconditionally(key, rows, tables);
    }

    /**
     * Stores a result only when no invalidation ran since {@code version} was
     * read (before the SELECT executed). Prevents a concurrent DML/apply from
     * losing its invalidation to a late cache population of the pre-mutation
     * rows.
     */
    public synchronized void putIfVersion(CacheKey key, List<Map<String, Object>> rows,
                                          Set<String> tables, long version) {
        if (version != mutationVersion) {
            return;
        }
        putUnconditionally(key, rows, tables);
    }

    private void putUnconditionally(CacheKey key, List<Map<String, Object>> rows, Set<String> tables) {
        if (!enabled || key == null || rows == null) {
            return;
        }
        long now = System.nanoTime();
        entries.put(key, new CachedResult(rows, tables == null ? Set.of() : tables, now, now + ttlNanos));
    }

    /** Returns the current cache invalidation generation. */
    public synchronized long getVersion() {
        return mutationVersion;
    }

    /** Removes every entry that depends on {@code tableName}; returns how many were dropped. */
    public synchronized int invalidateTable(String tableName) {
        if (tableName == null) {
            return invalidateAll();
        }
        mutationVersion++;
        int removed = 0;
        var iterator = entries.entrySet().iterator();
        while (iterator.hasNext()) {
            if (iterator.next().getValue().referencesTable(tableName)) {
                iterator.remove();
                removed++;
            }
        }
        return removed;
    }

    /** Drops every entry; returns how many were removed. */
    public synchronized int invalidateAll() {
        mutationVersion++;
        int removed = entries.size();
        entries.clear();
        return removed;
    }

    public synchronized int size() {
        return entries.size();
    }

    public synchronized long getHitCount() {
        return hitCount;
    }

    public synchronized long getMissCount() {
        return missCount;
    }

    public synchronized long getEvictionCount() {
        return evictionCount;
    }

    /** @return hit rate in [0, 1], or 0 when nothing has been looked up yet */
    public synchronized double getHitRate() {
        long total = hitCount + missCount;
        return total == 0 ? 0.0 : (double) hitCount / total;
    }

    /** @return a compact human-readable metrics summary */
    public synchronized String getSummary() {
        return "QueryResultCache{enabled=" + enabled
                + ", size=" + entries.size()
                + ", maxSize=" + maxSize
                + ", ttlSeconds=" + ttlSeconds
                + ", hits=" + hitCount + ", misses=" + missCount
                + ", evictions=" + evictionCount
                + ", hitRate=" + String.format(Locale.ROOT, "%.4f", getHitRate())
                + "}";
    }

    private static boolean resolveEnabled() {
        String prop = System.getProperty(ENABLED_KEY);
        if (prop != null && !prop.isBlank()) {
            return Boolean.parseBoolean(prop.trim());
        }
        return ConfigLoader.getBoolean(ENABLED_KEY, DEFAULT_ENABLED);
    }

    private static int resolveSize() {
        String prop = System.getProperty(SIZE_KEY);
        if (prop != null && !prop.isBlank()) {
            try {
                int value = Integer.parseInt(prop.trim());
                if (value > 0) {
                    return value;
                }
            } catch (NumberFormatException ignored) {
                // fall through to file/default
            }
        }
        int value = ConfigLoader.getInt(SIZE_KEY, DEFAULT_SIZE);
        return value > 0 ? value : DEFAULT_SIZE;
    }

    private static long resolveTtlSeconds() {
        String prop = System.getProperty(TTL_SECONDS_KEY);
        if (prop != null && !prop.isBlank()) {
            try {
                long value = Long.parseLong(prop.trim());
                if (value >= 0) {
                    return value;
                }
            } catch (NumberFormatException ignored) {
                // fall through to file/default
            }
        }
        long value = ConfigLoader.getLong(TTL_SECONDS_KEY, DEFAULT_TTL_SECONDS);
        return value >= 0 ? value : DEFAULT_TTL_SECONDS;
    }
}
