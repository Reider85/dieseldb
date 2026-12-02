package diesel;

import diesel.constraint.CheckConstraint;
import diesel.constraint.CheckViolationException;
import diesel.storage.json.JsonParserConfig;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

final class CheckConstraintEvaluator {
    private static final Map<String, List<QueryParser.Condition>> PARSED = new ConcurrentHashMap<>();
    private static final ConditionEvaluator EVALUATOR = new ConditionEvaluator();

    private CheckConstraintEvaluator() {
    }

    static void validateRow(Table table, Map<String, Object> row) {
        for (CheckConstraint check : table.getCheckConstraints()) {
            validate(table, check, row);
        }
    }

    static void validateExistingRows(Table table, CheckConstraint check) {
        for (Map<String, Object> row : table.getLiveRows()) {
            validate(table, check, row);
        }
    }

    private static void validate(Table table, CheckConstraint check, Map<String, Object> row) {
        List<QueryParser.Condition> conditions = conditions(table, check);
        if (conditions.isEmpty()) {
            return;
        }
        ThreeValuedLogic result = EVALUATOR.evaluateConditions3vl(row, conditions,
                table.getColumnTypes(), table.getColumnCollations(),
                new JsonParserConfig.Builder().build());
        if (result == ThreeValuedLogic.FALSE) {
            String label = check.getName() == null ? check.describe() : check.getName();
            throw new CheckViolationException("Check constraint violation on table " + table.getName()
                    + " (" + label + "): " + check.getExpression());
        }
    }

    private static List<QueryParser.Condition> conditions(Table table, CheckConstraint check) {
        String key = table.getName() + '\u0000' + check.getExpression();
        return PARSED.computeIfAbsent(key,
                ignored -> QueryParser.parseCheckConditions(check.getExpression(), table));
    }
}
