package diesel.expression;

import java.util.Map;

public interface Expression {
    Object evaluate(Map<String, Object> existingRow, Map<String, Object> excludedRow);

    default Object evaluate(Map<String, Object> existingRow, Map<String, Object> excludedRow,
                            EvaluationContext context) {
        return evaluate(existingRow, excludedRow);
    }
}
