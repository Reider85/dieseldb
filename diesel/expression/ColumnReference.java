package diesel.expression;

import java.util.Map;

public record ColumnReference(String column) implements Expression {
    @Override
    public Object evaluate(Map<String, Object> existingRow, Map<String, Object> excludedRow) {
        if (existingRow != null && existingRow.containsKey(column)) {
            return existingRow.get(column);
        }
        return excludedRow == null ? null : excludedRow.get(column);
    }
}
