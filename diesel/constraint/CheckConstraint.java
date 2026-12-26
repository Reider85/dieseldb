package diesel.constraint;

import java.io.Serializable;
import java.util.Locale;

public record CheckConstraint(String name, String tableName, String expression) implements Serializable, NamedConstraint {
    private static final long serialVersionUID = 1L;
    public CheckConstraint {
        if (expression == null || expression.isBlank()) {
            throw new IllegalArgumentException("CHECK expression must not be blank");
        }
        name = normalizeName(name);
        tableName = normalizeName(tableName);
        expression = expression.trim();
    }

    private static String normalizeName(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String unquoted = value.trim();
        if (unquoted.length() >= 2 && unquoted.charAt(0) == '"'
                && unquoted.charAt(unquoted.length() - 1) == '"') {
            unquoted = unquoted.substring(1, unquoted.length() - 1);
        }
        return unquoted.toUpperCase(Locale.ROOT);
    }

    public String getName() {
        return name;
    }

    public String getTableName() {
        return tableName;
    }

    public String getExpression() {
        return expression;
    }

    @Override
    public String describe() {
        return "CHECK (" + expression + ")";
    }
}
