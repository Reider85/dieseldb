package diesel.optimizer;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * A single persisted plan-feedback observation: the actual cardinality seen for
 * one operator of a (normalized) query, used to correct future CBO estimates.
 * All system-table columns are strings, like {@link RuntimeStats}.
 */
public record PlanFeedback(String queryHash, String operator, String tableName,
                           long estimatedRows, long actualRows, long recordedAtMillis) {
    public static final String TABLE = "DIESEL_PLAN_FEEDBACK";

    public static final String COL_QUERY_HASH = "QUERY_HASH";
    public static final String COL_OPERATOR = "OPERATOR";
    public static final String COL_TABLE_NAME = "TABLE_NAME";
    public static final String COL_ESTIMATED_ROWS = "ESTIMATED_ROWS";
    public static final String COL_ACTUAL_ROWS = "ACTUAL_ROWS";
    public static final String COL_RECORDED_AT = "RECORDED_AT";

    public static final List<String> COLUMNS = List.of(
            COL_QUERY_HASH, COL_OPERATOR, COL_TABLE_NAME, COL_ESTIMATED_ROWS, COL_ACTUAL_ROWS, COL_RECORDED_AT);

    private static final long MILLIS_PER_DAY = 86_400_000L;

    public PlanFeedback withCounts(long estimated, long actual, long nowMillis) {
        return new PlanFeedback(queryHash, operator, tableName, estimated, actual, nowMillis);
    }

    /** Weight of this observation: 1 when fresh, 0 at/after {@code decayDays}. */
    public double weight(long nowMillis, long decayDays) {
        if (decayDays <= 0) {
            return 0.0;
        }
        long ageDays = (nowMillis - recordedAtMillis) / MILLIS_PER_DAY;
        if (ageDays <= 0) {
            return 1.0;
        }
        if (ageDays >= decayDays) {
            return 0.0;
        }
        return 1.0 - (double) ageDays / decayDays;
    }

    public boolean expired(long nowMillis, long decayDays) {
        return weight(nowMillis, decayDays) <= 0.0;
    }

    /** Correction factor for an estimate: decayed toward neutral (1.0). */
    public double correctionFactor(long nowMillis, long decayDays, double maxFactor) {
        long estimated = Math.max(1L, estimatedRows);
        long actual = Math.max(0L, actualRows);
        double limit = maxFactor > 0 ? maxFactor : 10.0;
        double lower = 1.0 / limit;
        double ratio = (double) actual / estimated;
        double raw = lower <= limit ? Math.clamp(ratio, lower, limit) : lower;
        return 1.0 + (raw - 1.0) * weight(nowMillis, decayDays);
    }

    public Map<String, Object> toRow() {
        Map<String, Object> row = new HashMap<>();
        row.put(COL_QUERY_HASH, queryHash);
        row.put(COL_OPERATOR, operator);
        row.put(COL_TABLE_NAME, tableName);
        row.put(COL_ESTIMATED_ROWS, Long.toString(estimatedRows));
        row.put(COL_ACTUAL_ROWS, Long.toString(actualRows));
        row.put(COL_RECORDED_AT, Long.toString(recordedAtMillis));
        return row;
    }

    public static PlanFeedback fromRow(Map<String, Object> row) {
        if (row == null) {
            return null;
        }
        try {
            String hash = (String) row.get(COL_QUERY_HASH);
            String op = (String) row.get(COL_OPERATOR);
            String table = (String) row.get(COL_TABLE_NAME);
            if (hash == null || op == null || table == null) {
                return null;
            }
            long estimated = Long.parseLong(String.valueOf(row.get(COL_ESTIMATED_ROWS)));
            long actual = Long.parseLong(String.valueOf(row.get(COL_ACTUAL_ROWS)));
            long recorded = Long.parseLong(String.valueOf(row.get(COL_RECORDED_AT)));
            return new PlanFeedback(hash, op, table, estimated, actual, recorded);
        } catch (RuntimeException e) {
            return null;
        }
    }

    public String describe() {
        return queryHash + "/" + operator + "/" + tableName
                + ": estimated=" + estimatedRows + ", actual=" + actualRows;
    }
}
