package diesel.materializedview;

import diesel.Database;
import diesel.Table;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Executes the defining SELECT of a materialized view and maps its result onto
 * the ordinary {@link Table} that physically stores the view.
 */
public final class MaterializedViewRefresher {

    private final Database database;

    public MaterializedViewRefresher(Database database) {
        this.database = database;
    }

    /** Runs the defining SELECT and returns fresh rows without mutating the view. */
    public List<Map<String, Object>> collectRows(String selectSql) {
        return collectRows(selectSql, null);
    }

    /** Runs the defining SELECT in the given transaction so its writes are visible. */
    public List<Map<String, Object>> collectRows(String selectSql, java.util.UUID transactionId) {
        Object result = database.executeMaterializedViewDefinitionQuery(selectSql, transactionId);
        if (result == null) {
            return List.of();
        }
        if (!(result instanceof List<?> source)) {
            throw new IllegalStateException("Materialized view definition is not a SELECT: " + selectSql);
        }
        List<Map<String, Object>> rows = new ArrayList<>(source.size());
        for (Object item : source) {
            if (item instanceof Map<?, ?> map) {
                LinkedHashMap<String, Object> row = new LinkedHashMap<>();
                for (Map.Entry<?, ?> entry : map.entrySet()) {
                    if (entry.getKey() != null) {
                        row.put(String.valueOf(entry.getKey()), entry.getValue());
                    }
                }
                rows.add(row);
            }
        }
        return rows;
    }

    /** Derives the view columns from the first returned row, or the SELECT plan. */
    public List<String> inferColumns(String selectSql, List<Map<String, Object>> rows) {
        if (!rows.isEmpty()) {
            return new ArrayList<>(rows.get(0).keySet());
        }
        return database.inferMaterializedViewColumns(selectSql);
    }

    /** Derives column types from the first non-null value seen for each column. */
    public static Map<String, Class<?>> inferTypes(List<Map<String, Object>> rows, List<String> columns) {
        Map<String, Class<?>> types = new LinkedHashMap<>();
        for (String column : columns) {
            Class<?> type = String.class;
            for (Map<String, Object> row : rows) {
                Object value = findValue(row, column);
                if (value != null) {
                    type = value.getClass();
                    break;
                }
            }
            types.put(column, type);
        }
        return types;
    }

    /** Re-keys each source row to the physical table's column names. */
    public static List<Map<String, Object>> mapToTableColumns(List<Map<String, Object>> rows, Table table) {
        List<String> columns = table.getColumns();
        List<Map<String, Object>> mapped = new ArrayList<>(rows.size());
        for (Map<String, Object> row : rows) {
            if (row.size() == columns.size() && columns.stream().allMatch(row::containsKey)) {
                mapped.add(row);
                continue;
            }
            LinkedHashMap<String, Object> target = new LinkedHashMap<>();
            for (String column : columns) {
                target.put(column, findValue(row, column));
            }
            mapped.add(target);
        }
        return mapped;
    }

    private static Object findValue(Map<String, Object> row, String column) {
        Object direct = row.get(column);
        if (direct != null || row.containsKey(column)) {
            return direct;
        }
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(column)) {
                return entry.getValue();
            }
        }
        return null;
    }
}
