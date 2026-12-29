package diesel.optimizer;

import diesel.ConfigLoader;
import diesel.Database;
import diesel.Table;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public final class RuntimeStatisticsCollector {
    public static final String HISTORY_TABLE = "DIESEL_STATS_HISTORY";

    public static final String COL_TABLE = "TABLE_NAME";
    public static final String COL_OPERATOR = "OPERATOR";
    public static final String COL_ESTIMATED = "ESTIMATED_ROWS";
    public static final String COL_ACTUAL = "ACTUAL_ROWS";
    public static final String COL_ELAPSED_MS = "ELAPSED_MS";
    public static final String COL_RECORDED_AT = "RECORDED_AT";

    public static final List<String> HISTORY_COLUMNS = List.of(
            COL_TABLE, COL_OPERATOR, COL_ESTIMATED, COL_ACTUAL, COL_ELAPSED_MS, COL_RECORDED_AT);

    private static final String DIVERGENCE_KEY = "runtime_stats.divergence.factor";
    private static final String AUTO_ANALYZE_KEY = "runtime_stats.auto_analyze.enabled";
    private static final String HISTORY_MAX_KEY = "runtime_stats.history.max.rows";
    private static final double DEFAULT_DIVERGENCE = 10.0;
    private static final boolean DEFAULT_AUTO_ANALYZE = true;
    private static final int DEFAULT_HISTORY_MAX = 1000;

    private static final ThreadLocal<Boolean> ACTIVE = ThreadLocal.withInitial(() -> false);
    private static final ThreadLocal<List<RuntimeStats>> SAMPLES = ThreadLocal.withInitial(ArrayList::new);

    private RuntimeStatisticsCollector() {
    }

    public static void beginQuery() {
        ACTIVE.set(true);
        SAMPLES.get().clear();
    }

    public static boolean isActive() {
        return ACTIVE.get();
    }

    public static void recordQuery(Table table, String operator, long estimatedRows,
                              long actualRows, long elapsedNanos) {
        if (!isActive() || table == null) {
            return;
        }
        SAMPLES.get().add(new RuntimeStats(operator, table.getName(), estimatedRows, actualRows,
                elapsedNanos, System.currentTimeMillis()));
    }

    public static List<RuntimeStats> endQuery() {
        ACTIVE.set(false);
        List<RuntimeStats> result = List.copyOf(SAMPLES.get());
        SAMPLES.get().clear();
        return result;
    }

    public static double divergenceFactor() {
        String property = System.getProperty(DIVERGENCE_KEY);
        if (property != null) {
            try {
                double value = Double.parseDouble(property.trim());
                if (value > 0) {
                    return value;
                }
            } catch (NumberFormatException ignored) {
                return ConfigLoader.getDouble(DIVERGENCE_KEY, DEFAULT_DIVERGENCE);
            }
        }
        double value = ConfigLoader.getDouble(DIVERGENCE_KEY, DEFAULT_DIVERGENCE);
        return value > 0 ? value : DEFAULT_DIVERGENCE;
    }

    public static boolean autoAnalyzeEnabled() {
        String property = System.getProperty(AUTO_ANALYZE_KEY);
        if (property != null) {
            return Boolean.parseBoolean(property.trim());
        }
        return ConfigLoader.getBoolean(AUTO_ANALYZE_KEY, DEFAULT_AUTO_ANALYZE);
    }

    public static void process(Database database, List<RuntimeStats> samples) {
        if (samples.isEmpty()) {
            return;
        }
        persist(database, samples);
        String queryHash = PlanFeedbackStore.currentHash();
        if (database != null && queryHash != null) {
            PlanFeedbackStore store = database.getPlanFeedbackStore();
            store.learn(database, queryHash, samples);
            store.flush(database);
        }
        if (!autoAnalyzeEnabled()) {
            return;
        }
        double factor = divergenceFactor();
        for (RuntimeStats sample : samples) {
            if (!sample.exceedsEstimate(factor)
                    || (!RuntimeStats.SCAN.equals(sample.operator())
                    && !RuntimeStats.JOIN.equals(sample.operator()))) {
                continue;
            }
            Table table = database == null ? null : database.getTable(sample.tableName());
            if (table != null && !StatisticsCollector.STATS_TABLE.equals(table.getName())) {
                StatisticsCollector.analyzeAsync(database, table);
            }
        }
    }

    private static void persist(Database database, List<RuntimeStats> samples) {
        if (database == null) {
            return;
        }
        try {
            Table history = database.ensureStatsHistoryTable();
            int maxRows = historyMaxRows();
            history.withWriteLock(() -> {
                for (RuntimeStats sample : samples) {
                    history.addRow(sample.toRow());
                }
                while (maxRows > 0 && history.getLiveRowCount() > maxRows) {
                    history.removeRow(0);
                }
            });
        } catch (RuntimeException e) {
            LoggerFactory.getLogger(RuntimeStatisticsCollector.class)
                    .warn("Failed to persist runtime statistics: {}", e.toString());
        }
    }

    public static long estimatedRows(Table table) {
        return estimatedRows(table, RuntimeStats.SCAN);
    }

    public static long estimatedRows(Table table, String operator) {
        if (table == null) {
            return 0;
        }
        long rows = rawEstimatedRows(table);
        String queryHash = PlanFeedbackStore.currentHash();
        if (queryHash != null && table.getDatabase() != null) {
            double factor = table.getDatabase().getPlanFeedbackStore()
                    .factor(queryHash, operator, table.getName(), rows);
            if (factor > 0 && factor != 1.0) {
                rows = Math.max(0, Math.round(rows * factor));
            }
        }
        return Math.max(0, rows);
    }

    /** Estimate straight from stored ANALYZE statistics, without feedback correction. */
    public static long rawEstimatedRows(Table table) {
        if (table == null) {
            return 0;
        }
        Map<String, ColumnStatistics> stats = table.getColumnStatistics();
        if (stats == null || stats.isEmpty()) {
            return Math.max(0, table.getLiveRowCount());
        }
        long rows = 0;
        for (ColumnStatistics columnStats : stats.values()) {
            rows = Math.max(rows, columnStats.getRowCount());
        }
        return Math.max(0, rows);
    }

    private static int historyMaxRows() {
        String property = System.getProperty(HISTORY_MAX_KEY);
        if (property != null) {
            try {
                return Integer.parseInt(property.trim());
            } catch (NumberFormatException ignored) {
                return ConfigLoader.getInt(HISTORY_MAX_KEY, DEFAULT_HISTORY_MAX);
            }
        }
        return ConfigLoader.getInt(HISTORY_MAX_KEY, DEFAULT_HISTORY_MAX);
    }
}
