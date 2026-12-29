package diesel.optimizer;

import java.util.Locale;
import java.util.Map;

public record RuntimeStats(String operator, String tableName, long estimatedRows,
                           long actualRows, long elapsedNanos, long recordedAtMillis) {
    public static final String SCAN = "scan";
    public static final String JOIN = "join";
    public static final String JOIN_BUILD = "join-build";
    public static final String SELECT = "select";

    public double divergenceFactor() {
        long high = Math.max(estimatedRows, actualRows);
        long low = Math.clamp(estimatedRows, 1L, Math.max(1L, actualRows));
        return (double) high / low;
    }

    public boolean exceedsEstimate(double factor) {
        return factor > 0 && (double) actualRows > factor * Math.max(1L, estimatedRows);
    }

    public Map<String, Object> toRow() {
        Map<String, Object> row = new java.util.HashMap<>();
        row.put(RuntimeStatisticsCollector.COL_TABLE, tableName);
        row.put(RuntimeStatisticsCollector.COL_OPERATOR, operator);
        row.put(RuntimeStatisticsCollector.COL_ESTIMATED, Long.toString(estimatedRows));
        row.put(RuntimeStatisticsCollector.COL_ACTUAL, Long.toString(actualRows));
        row.put(RuntimeStatisticsCollector.COL_ELAPSED_MS,
                String.format(Locale.ROOT, "%.3f", elapsedNanos / 1_000_000.0));
        row.put(RuntimeStatisticsCollector.COL_RECORDED_AT, Long.toString(recordedAtMillis));
        return row;
    }

    public String describe() {
        return "  " + operator + ' ' + tableName
                + ": estimated rows=" + estimatedRows
                + ", actual rows=" + actualRows
                + ", elapsed=" + String.format(Locale.ROOT, "%.3f", elapsedNanos / 1_000_000.0) + " ms";
    }
}
