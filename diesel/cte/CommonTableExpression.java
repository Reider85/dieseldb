package diesel.cte;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import diesel.Database;
import diesel.Table;

/**
 * Prompt4 #76: one named CTE definition. The defining SELECT is executed at
 * most once, on first resolution, and its rows are kept in an in-memory virtual
 * table that behaves like a regular table for the outer query.
 */
public final class CommonTableExpression {
    private final String name;
    private final String sql;
    private final Database database;
    private Table table;
    private boolean materializing;

    public CommonTableExpression(String name, String sql, Database database) {
        this.name = name;
        this.sql = sql;
        this.database = database;
    }

    public String getName() {
        return name;
    }

    public String getSql() {
        return sql;
    }

    /** Returns the materialized table, evaluating the defining SELECT on first use. */
    public Table getTable() {
        if (table == null) {
            if (materializing) {
                throw new IllegalArgumentException("Recursive CTE reference is not supported: " + name);
            }
            materializing = true;
            try {
                table = materialize();
            } finally {
                materializing = false;
            }
        }
        return table;
    }

    private Table materialize() {
        Object result = database.executeQuery(sql, null);
        if (!(result instanceof List<?> rawRows)) {
            throw new IllegalArgumentException("CTE must return a row set: " + sql);
        }
        List<Map<String, Object>> rows = new ArrayList<>();
        Map<String, Class<?>> columnTypes = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (Object raw : rawRows) {
            if (!(raw instanceof Map<?, ?> map)) {
                throw new IllegalArgumentException("CTE returned a non-row result: " + sql);
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> row = (Map<String, Object>) map;
            rows.add(row);
            for (Map.Entry<String, Object> entry : row.entrySet()) {
                if (!columnTypes.containsKey(entry.getKey()) && entry.getValue() != null) {
                    columnTypes.put(entry.getKey(), entry.getValue().getClass());
                }
            }
        }

        List<String> columns = new ArrayList<>();
        if (!rows.isEmpty()) {
            columns.addAll(rows.get(0).keySet());
        }
        for (String column : new ArrayList<>(columnTypes.keySet())) {
            if (!columns.contains(column)) {
                columns.add(column);
            }
        }
        for (String column : new ArrayList<>(columns)) {
            columnTypes.putIfAbsent(column, String.class);
        }

        Table virtualTable = new Table(database, name, columns, columnTypes, null, null);
        for (Map<String, Object> row : rows) {
            virtualTable.addRow(row);
        }
        return virtualTable;
    }
}
