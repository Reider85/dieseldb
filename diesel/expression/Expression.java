package diesel.expression;

import java.util.Map;

public interface Expression {
    Object evaluate(Map<String, Object> existingRow, Map<String, Object> excludedRow);
}
