package diesel.expression;

import java.util.Map;

public final class ExcludedReference implements Expression {
    private final String column;

    public ExcludedReference(String column) {
        this.column = column;
    }

    @Override
    public Object evaluate(Map<String, Object> existingRow, Map<String, Object> excludedRow) {
        return excludedRow == null ? null : excludedRow.get(column);
    }
}
