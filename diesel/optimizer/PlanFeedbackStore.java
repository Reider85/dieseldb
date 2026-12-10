package diesel.optimizer;

import diesel.ConfigLoader;
import diesel.Database;
import diesel.Table;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Persistent cardinality feedback keyed by (normalized query hash, operator,
 * table). Learning happens on ordinary SELECTs as well as EXPLAIN ANALYZE;
 * corrections are applied by the CBO before the next plan is chosen.
 */
public final class PlanFeedbackStore {
    public record Key(String queryHash, String operator, String tableName) {
    }

    public record QueryContext(Database database, String queryHash, QueryContext previous) {
    }

    private static final ThreadLocal<QueryContext> CURRENT = new ThreadLocal<>();

    private final ConcurrentHashMap<Key, PlanFeedback> entries = new ConcurrentHashMap<>();
    private volatile Clock clock = Clock.systemUTC();

    public static void setCurrentQuery(Database database, String queryHash) {
        if (database == null || queryHash == null) {
            clearCurrentQuery();
            return;
        }
        CURRENT.set(new QueryContext(database, queryHash, CURRENT.get()));
    }

    public static void clearCurrentQuery() {
        QueryContext current = CURRENT.get();
        if (current != null && current.previous() != null) {
            CURRENT.set(current.previous());
        } else {
            CURRENT.remove();
        }
    }

    public static QueryContext current() {
        return CURRENT.get();
    }

    public static String currentHash() {
        QueryContext ctx = CURRENT.get();
        return ctx == null ? null : ctx.queryHash();
    }

    void setClockForTest(Clock clock) {
        this.clock = clock;
    }

    public boolean enabled() {
        return ConfigLoader.getPlanFeedbackEnabled();
    }

    public void learn(Database database, String queryHash, List<RuntimeStats> samples) {
        if (!enabled() || database == null || queryHash == null || samples == null || samples.isEmpty()) {
            return;
        }
        long now = clock.millis();
        for (RuntimeStats sample : samples) {
            if (!RuntimeStats.SCAN.equals(sample.operator())
                    && !RuntimeStats.JOIN.equals(sample.operator())
                    && !RuntimeStats.JOIN_BUILD.equals(sample.operator())) {
                continue;
            }
            if (sample.tableName() == null) {
                continue;
            }
            long estimated = sample.estimatedRows();
            if (RuntimeStats.SCAN.equals(sample.operator())) {
                Table table = findTable(database, sample.tableName());
                if (table != null) {
                    estimated = RuntimeStatisticsCollector.rawEstimatedRows(table);
                }
            }
            PlanFeedback feedback = new PlanFeedback(queryHash, sample.operator(), sample.tableName(),
                    estimated, sample.actualRows(), now);
            entries.put(keyOf(feedback), feedback);
        }
        prune(now);
    }

    /** Correction factor for an estimate, already decayed and clamped. */
    public double factor(String queryHash, String operator, String tableName) {
        return factor(queryHash, operator, tableName, -1L);
    }

    /**
     * Correction factor for an estimate. When {@code currentRawEstimate} is
     * supplied and no longer matches the estimate at learning time, ANALYZE has
     * refreshed the statistics and the feedback must not be applied twice.
     */
    public double factor(String queryHash, String operator, String tableName, long currentRawEstimate) {
        if (!enabled() || queryHash == null || operator == null || tableName == null) {
            return 1.0;
        }
        PlanFeedback feedback = entries.get(new Key(queryHash, operator, tableName));
        if (feedback == null) {
            return 1.0;
        }
        if (currentRawEstimate >= 0 && feedback.estimatedRows() != currentRawEstimate) {
            return 1.0;
        }
        long now = clock.millis();
        if (feedback.expired(now, ConfigLoader.getPlanFeedbackDecayDays())) {
            entries.remove(new Key(queryHash, operator, tableName));
            return 1.0;
        }
        return feedback.correctionFactor(now, ConfigLoader.getPlanFeedbackDecayDays(),
                ConfigLoader.getPlanFeedbackMaxFactor());
    }

    /**
     * Applies the learned cardinality delta to a raw estimate. A zero raw
     * estimate means "use the learned actual cardinality" (with decay/clamp).
     */
    public long correctedRows(String queryHash, String operator, String tableName, long rawRows) {
        if (!enabled() || queryHash == null || operator == null || tableName == null) {
            return rawRows;
        }
        PlanFeedback feedback = entries.get(new Key(queryHash, operator, tableName));
        if (feedback == null) {
            return rawRows;
        }
        long now = clock.millis();
        long decayDays = ConfigLoader.getPlanFeedbackDecayDays();
        if (feedback.expired(now, decayDays)) {
            entries.remove(new Key(queryHash, operator, tableName));
            return rawRows;
        }
        double maxFactor = ConfigLoader.getPlanFeedbackMaxFactor();
        long estimated = Math.max(1L, feedback.estimatedRows());
        long actual = Math.max(0L, feedback.actualRows());
        long clampedActual = Math.min(actual, Math.round(estimated * maxFactor));
        long delta = Math.round((clampedActual - estimated) * feedback.weight(now, decayDays));
        if (delta == 0) {
            return rawRows;
        }
        long baseline = rawRows > 0 ? rawRows : estimated;
        return Math.max(1L, baseline + delta);
    }

    public int size() {
        return entries.size();
    }

    public PlanFeedback get(String queryHash, String operator, String tableName) {
        return entries.get(new Key(queryHash, operator, tableName));
    }

    public void loadFrom(List<PlanFeedback> rows) {
        entries.clear();
        if (rows == null) {
            return;
        }
        for (PlanFeedback row : rows) {
            if (row != null) {
                entries.put(keyOf(row), row);
            }
        }
    }

    public void clear(Database database) {
        entries.clear();
        if (database == null) {
            return;
        }
        try {
            Table table = database.ensurePlanFeedbackTable();
            table.withWriteLock(() -> table.replaceRowsAtomically(List.of()));
            table.saveToFile(PlanFeedback.TABLE);
        } catch (RuntimeException e) {
            LoggerFactory.getLogger(PlanFeedbackStore.class)
                    .warn("Failed to clear plan feedback: {}", e.toString());
        }
    }

    private static Table findTable(Database database, String name) {
        return database.findTable(name);
    }

    private static Key keyOf(PlanFeedback feedback) {
        return new Key(feedback.queryHash(), feedback.operator(), feedback.tableName());
    }

    private void prune(long now) {
        int max = ConfigLoader.getPlanFeedbackMaxEntries();
        long decayDays = ConfigLoader.getPlanFeedbackDecayDays();
        List<Key> expired = new ArrayList<>();
        for (Key key : entries.keySet()) {
            if (entries.get(key).expired(now, decayDays)) {
                expired.add(key);
            }
        }
        for (Key key : expired) {
            entries.remove(key);
        }
        while (entries.size() > max) {
            Key oldest = null;
            for (Key key : entries.keySet()) {
                if (oldest == null || entries.get(key).recordedAtMillis()
                        < entries.get(oldest).recordedAtMillis()) {
                    oldest = key;
                }
            }
            if (oldest == null) {
                break;
            }
            entries.remove(oldest);
        }
    }

    /** Flushes learned feedback to its system table (called on close/EXPLAIN ANALYZE). */
    public void flush(Database database) {
        if (database == null || entries.isEmpty()) {
            return;
        }
        try {
            Table table = database.ensurePlanFeedbackTable();
            List<Map<String, Object>> rows = new ArrayList<>();
            for (PlanFeedback feedback : entries.values()) {
                rows.add(feedback.toRow());
            }
            table.withWriteLock(() -> table.replaceRowsAtomically(rows));
            table.saveToFile(PlanFeedback.TABLE);
        } catch (RuntimeException e) {
            LoggerFactory.getLogger(PlanFeedbackStore.class)
                    .warn("Failed to persist plan feedback: {}", e.toString());
        }
    }
}
