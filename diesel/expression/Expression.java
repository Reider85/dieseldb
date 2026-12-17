package diesel.expression;

import java.util.Map;

public sealed interface Expression
        permits LiteralExpression, ColumnReference, ExcludedReference,
                ArithmeticExpression, FunctionExpression {
    Object evaluate(Map<String, Object> existingRow, Map<String, Object> excludedRow);

    default Object evaluate(Map<String, Object> existingRow, Map<String, Object> excludedRow,
                            EvaluationContext context) {
        return evaluate(existingRow, excludedRow);
    }
}
