package diesel;

import diesel.storage.json.JsonParserConfig;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

public final class ViewConditionEvaluator {

    private static final Map<String, List<QueryParser.Condition>> PARSED = new ConcurrentHashMap<>();
    private static final ConditionEvaluator EVALUATOR = new ConditionEvaluator();

    private ViewConditionEvaluator() {
    }

    public static boolean satisfies(Table table, String viewName, String where, Map<String, Object> row) {
        if (where == null || where.isBlank()) {
            return true;
        }
        String key = table.getName() + '\u0000' + viewName + '\u0000' + where;
        List<QueryParser.Condition> conditions = PARSED.computeIfAbsent(key,
                ignored -> parse(where, viewName, table));
        Map<String, Object> cased = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        if (row != null) {
            for (Map.Entry<String, Object> entry : row.entrySet()) {
                if (entry.getKey() != null) {
                    cased.put(entry.getKey(), entry.getValue());
                }
            }
        }
        ThreeValuedLogic result = EVALUATOR.evaluateConditions3vl(cased, conditions,
                table.getColumnTypes(), table.getColumnCollations(), new JsonParserConfig.Builder().build());
        return result.isTrue();
    }

    private static List<QueryParser.Condition> parse(String where, String viewName, Table table) {
        List<QueryParser.Condition> conditions = QueryParser.parseCheckConditions(where, table);
        for (QueryParser.Condition condition : conditions) {
            stripQualifier(condition, viewName, table.getName());
        }
        return conditions;
    }

    private static void stripQualifier(QueryParser.Condition condition, String viewName, String tableName) {
        if (condition == null) {
            return;
        }
        condition.column = strip(condition.column, viewName, tableName);
        condition.rightColumn = strip(condition.rightColumn, viewName, tableName);
        if (condition.subConditions != null) {
            for (QueryParser.Condition sub : condition.subConditions) {
                stripQualifier(sub, viewName, tableName);
            }
        }
    }

    private static String strip(String column, String viewName, String tableName) {
        if (column == null) {
            return null;
        }
        for (String qualifier : new String[]{viewName, tableName}) {
            if (qualifier != null) {
                String prefix = qualifier + ".";
                if (column.regionMatches(true, 0, prefix, 0, prefix.length())) {
                    return column.substring(prefix.length());
                }
            }
        }
        return column;
    }
}
