package diesel.cache;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * One cached SELECT result (prompt4 #154): a defensive copy of the result row
 * maps, the set of tables the statement depends on (used for per-table
 * invalidation on DML/FLUSH), and the TTL deadline expressed in
 * {@link System#nanoTime()} milliseconds-independent nanos.
 */
public final class CachedResult {

    private final List<Map<String, Object>> rows;
    private final Set<String> tables;
    private final long createdAtNanos;
    private final long expiresAtNanos;

    public CachedResult(List<Map<String, Object>> rows, Set<String> tables,
                        long createdAtNanos, long expiresAtNanos) {
        this.rows = copyRows(rows);
        this.tables = Set.copyOf(tables);
        this.createdAtNanos = createdAtNanos;
        this.expiresAtNanos = expiresAtNanos;
    }

    /** @return a fresh copy of the cached rows so callers cannot mutate the cache */
    public List<Map<String, Object>> copyRows() {
        return copyRows(rows);
    }

    public Set<String> getTables() {
        return tables;
    }

    public long getCreatedAtNanos() {
        return createdAtNanos;
    }

    public long getExpiresAtNanos() {
        return expiresAtNanos;
    }

    /** @return true once the TTL deadline has been reached */
    public boolean isExpired(long nowNanos) {
        return nowNanos - expiresAtNanos >= 0;
    }

    /** @return true when this entry depends on the given table (case-insensitive) */
    public boolean referencesTable(String tableName) {
        if (tableName == null) {
            return true;
        }
        for (String table : tables) {
            if (table.equalsIgnoreCase(tableName)) {
                return true;
            }
        }
        return false;
    }

    private static List<Map<String, Object>> copyRows(List<Map<String, Object>> source) {
        List<Map<String, Object>> copy = new ArrayList<>(source.size());
        for (Map<String, Object> row : source) {
            copy.add(row == null ? null : new LinkedHashMap<>(row));
        }
        return copy;
    }
}
