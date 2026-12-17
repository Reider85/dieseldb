package diesel.expression;

import java.util.Map;

public record LiteralExpression(Object value) implements Expression {
    @Override
    public Object evaluate(Map<String, Object> existingRow, Map<String, Object> excludedRow) {
        return value;
    }
}
