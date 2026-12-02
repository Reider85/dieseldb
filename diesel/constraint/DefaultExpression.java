package diesel.constraint;

import java.io.Serializable;

/**
 * Column-level DEFAULT expression (prompt4 #92). The expression text is
 * stored verbatim so it can be rendered by SHOW CREATE TABLE and recompiled
 * after a restart.
 */
public final class DefaultExpression implements Serializable {
    private static final long serialVersionUID = 1L;
    private final String column;
    private final String expression;

    public DefaultExpression(String column, String expression) {
        if (column == null || column.isBlank()) {
            throw new IllegalArgumentException("DEFAULT requires a column name");
        }
        if (expression == null || expression.isBlank()) {
            throw new IllegalArgumentException("Empty DEFAULT expression for column " + column);
        }
        this.column = column;
        this.expression = expression.trim();
    }

    public String getColumn() {
        return column;
    }

    public String getExpression() {
        return expression;
    }

    public String describe() {
        return "DEFAULT " + expression;
    }
}
