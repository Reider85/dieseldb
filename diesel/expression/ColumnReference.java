package diesel.expression;

import java.util.Map;

public final class ColumnReference implements Expression {
    private final String column;

    public ColumnReference(String column) {
        this.column = column;
    }

    @Override
    public Object evaluate(Map<String, Object> existingRow, Map<String, Object> excludedRow) {
        if (existingRow != null && existingRow.containsKey(column)) {
            return existingRow.get(column);
        }
        return excludedRow == null ? null : excludedRow.get(column);
    }
}
