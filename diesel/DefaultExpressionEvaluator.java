package diesel;

import diesel.expression.EvaluationContext;
import diesel.expression.Expression;
import diesel.expression.ExpressionParser;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Compiles and evaluates column DEFAULT expressions (prompt4 #92). */
final class DefaultExpressionEvaluator {
    private static final ConcurrentHashMap<String, Expression> COMPILED = new ConcurrentHashMap<>();

    private DefaultExpressionEvaluator() {
    }

    static boolean hasDefault(Table table, String column) {
        return table.getDefaultExpression(column) != null;
    }

    static Object evaluate(Table table, String column, Map<String, Object> row, String currentUser) {
        String text = table.getDefaultExpression(column);
        if (text == null) {
            return null;
        }
        String key = table.getName() + '\u0000' + column + '\u0000' + text;
        Expression expression = COMPILED.computeIfAbsent(key, ignored -> compile(table, column, text));
        EvaluationContext context = new EvaluationContext(currentUser,
                diesel.function.CurrentTenantFunction.currentTenant(), LocalDateTime::now,
                name -> lookupSequence(table, name), name -> lookupCurrSequence(table, name));
        return expression.evaluate(row, null, context);
    }

    /** Evaluates a DEFAULT and coerces it to the column type (prompt4 #148 backfill). */
    static Object evaluateForColumn(Table table, String column, Map<String, Object> row,
                                    String currentUser, Class<?> expectedType) {
        return InsertQuery.convertValue(evaluate(table, column, row, currentUser), column, expectedType);
    }

    private static Expression compile(Table table, String column, String text) {
        Map<String, Class<?>> columnTypes = table.getColumnTypes();
        return new ExpressionParser(columnTypes, QueryParser::parseDefaultLiteral, true)
                .parse(text, columnTypes.get(column));
    }

    private static Object lookupSequence(Table table, String name) {
        Map<String, Sequence> sequences = table.getSequences();
        Sequence sequence = sequences.get(name);
        if (sequence == null) {
            for (Map.Entry<String, Sequence> entry : sequences.entrySet()) {
                if (entry.getValue().getName().equalsIgnoreCase(name)) {
                    sequence = entry.getValue();
                    break;
                }
            }
        }
        if (sequence != null) {
            return sequence.nextValue();
        }
        SequenceManager manager = SequenceManager.CURRENT.get();
        if (manager != null && manager.hasSequence(name)) {
            return manager.nextVal(name);
        }
        throw new IllegalArgumentException("Unknown sequence '" + name
                + "' in DEFAULT expression on table " + table.getName());
    }

    private static Object lookupCurrSequence(Table table, String name) {
        SequenceManager manager = SequenceManager.CURRENT.get();
        if (manager != null && manager.hasSequence(name)) {
            return manager.currVal(name);
        }
        throw new IllegalArgumentException("Unknown sequence '" + name
                + "' in DEFAULT expression on table " + table.getName());
    }
}
