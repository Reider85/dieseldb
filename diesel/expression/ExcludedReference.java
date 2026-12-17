package diesel.expression;

import java.util.Map;

public record ExcludedReference(String column) implements Expression {
    @Override
    public Object evaluate(Map<String, Object> existingRow, Map<String, Object> excludedRow) {
        return excludedRow == null ? null : excludedRow.get(column);
    }
}
