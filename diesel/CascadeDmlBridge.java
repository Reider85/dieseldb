package diesel;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Public bridge that lets the constraint package run DML against child tables.
 * DeleteQuery, UpdateQuery and QueryParser.Condition are package-private, so
 * CascadeExecutor cannot construct them directly from diesel.constraint.
 */
public final class CascadeDmlBridge {
    private CascadeDmlBridge() {
        throw new AssertionError("Utility class, do not instantiate");
    }

    public static void deleteRows(Table child, String column, List<Object> keyValues) {
        String resolved = resolveColumn(child, column);
        QueryParser.Condition condition = new QueryParser.Condition(resolved, keyValues, null, false);
        new DeleteQuery(List.of(condition)).execute(child);
    }

    public static void updateRows(Table child, String column, Object newValue, List<Object> oldValues) {
        String resolved = resolveColumn(child, column);
        Map<String, Object> updates = Collections.singletonMap(resolved, newValue);
        QueryParser.Condition condition = new QueryParser.Condition(resolved, oldValues, null, false);
        new UpdateQuery(updates, List.of(condition)).execute(child);
    }

    private static String resolveColumn(Table table, String column) {
        if (column != null) {
            for (String existing : table.getColumnTypes().keySet()) {
                if (existing.equalsIgnoreCase(column)) {
                    return existing;
                }
            }
        }
        return column;
    }

    /**
     * Makes cascaded child changes visible to the enclosing transaction or
     * flushes them when the parent statement runs in auto-commit mode.
     */
    public static void afterCascade(Table table, String tableName) {
        MvccReadContext.Context context = MvccReadContext.get();
        Transaction transaction = context == null ? null : context.getTransaction();
        if (transaction != null && transaction.isActive()) {
            if (!transaction.getModifiedTables().containsKey(tableName)) {
                transaction.registerModifiedTable(tableName, table);
            }
        } else {
            table.saveToFileDebounced(tableName);
        }
    }
}
