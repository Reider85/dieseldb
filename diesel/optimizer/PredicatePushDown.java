package diesel.optimizer;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class PredicatePushDown {
    private PredicatePushDown() {
    }

    public static Map<String, List<ColumnFilter>> pushDown(List<ColumnFilter> filters,
                                                           Collection<String> tableNames) {
        Map<String, List<ColumnFilter>> pushed = new LinkedHashMap<>();
        if (filters == null || filters.isEmpty() || tableNames == null || tableNames.isEmpty()) {
            return pushed;
        }
        for (ColumnFilter filter : filters) {
            if (filter == null || !filter.isIndexable()) {
                continue;
            }
            String table = tableOf(filter);
            if (table == null) {
                continue;
            }
            String resolved = resolveTable(table, tableNames);
            if (resolved == null) {
                continue;
            }
            pushed.computeIfAbsent(resolved, key -> new ArrayList<>()).add(filter);
        }
        return pushed;
    }

    public static String tableOf(ColumnFilter filter) {
        if (filter == null || filter.getColumn() == null) {
            return null;
        }
        int dot = filter.getColumn().lastIndexOf('.');
        if (dot <= 0 || dot == filter.getColumn().length() - 1) {
            return null;
        }
        return filter.getColumn().substring(0, dot);
    }

    public static String bareColumn(ColumnFilter filter) {
        if (filter == null || filter.getColumn() == null) {
            return null;
        }
        int dot = filter.getColumn().lastIndexOf('.');
        return dot < 0 ? filter.getColumn() : filter.getColumn().substring(dot + 1);
    }

    private static String resolveTable(String candidate, Collection<String> tableNames) {
        for (String table : tableNames) {
            if (table != null && table.equalsIgnoreCase(candidate)) {
                return table;
            }
        }
        return null;
    }

    public static String describe(ColumnFilter filter) {
        String column = bareColumn(filter);
        String operator = filter.getOperator() == null ? "" : filter.getOperator().name();
        String value = switch (filter.getOperator()) {
            case IN -> filter.getInValues().toString();
            case IS_NULL, IS_NOT_NULL -> "";
            default -> String.valueOf(filter.getValue());
        };
        return column + " " + operator + (value.isEmpty() ? "" : " " + value);
    }
}
