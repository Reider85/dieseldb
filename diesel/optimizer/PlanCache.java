package diesel.optimizer;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

public final class PlanCache {
    private static final int DEFAULT_MAX_SIZE = 512;

    private final LinkedHashMap<PlanCacheKey, PlanDecision> entries;
    private long hitCount;
    private long missCount;
    private long planningTimeSavedNanos;

    public PlanCache() {
        this(DEFAULT_MAX_SIZE);
    }

    public PlanCache(int maxSize) {
        int size = Math.max(1, maxSize);
        this.entries = new LinkedHashMap<>(size * 4 / 3 + 1, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<PlanCacheKey, PlanDecision> eldest) {
                return size() > size;
            }
        };
    }

    public synchronized PlanDecision get(PlanCacheKey key) {
        if (key == null) {
            return null;
        }
        PlanDecision decision = entries.get(key);
        if (decision == null) {
            missCount++;
            return null;
        }
        hitCount++;
        return decision;
    }

    public synchronized void put(PlanCacheKey key, PlanDecision decision) {
        put(key, decision, 0L);
    }

    public synchronized void put(PlanCacheKey key, PlanDecision decision, long planningNanos) {
        if (key == null || decision == null) {
            return;
        }
        entries.put(key, decision);
        planningTimeSavedNanos += Math.max(0L, planningNanos);
    }

    public synchronized void invalidateAll() {
        entries.clear();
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

    public synchronized long getPlanningTimeSavedNanos() {
        return planningTimeSavedNanos;
    }

    public synchronized String getSummary() {
        long lookups = hitCount + missCount;
        double hitRate = lookups == 0 ? 0.0 : (double) hitCount / lookups;
        return "PlanCache{size=" + entries.size()
                + ", hits=" + hitCount + ", misses=" + missCount
                + ", hitRate=" + String.format(Locale.ROOT, "%.4f", hitRate)
                + ", planningSavedMs=" + (planningTimeSavedNanos / 1_000_000) + "}";
    }
}
