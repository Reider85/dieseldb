package diesel.function;

import diesel.expression.EvaluationContext;
import diesel.expression.Expression;
import diesel.expression.ExpressionParser;
import java.io.Serializable;
import java.math.BigDecimal;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public final class DefaultArgument implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final ConcurrentHashMap<String, Expression> COMPILED = new ConcurrentHashMap<>();

    private final String expression;

    public DefaultArgument(String expression) {
        if (expression == null || expression.isBlank()) {
            throw new IllegalArgumentException("Default argument expression must not be empty");
        }
        this.expression = expression.trim();
    }

    public String expression() {
        return expression;
    }

    public Object value() {
        Expression parsed = COMPILED.computeIfAbsent(expression,
                text -> new ExpressionParser(Map.of(), DefaultArgument::parseLiteral, true)
                        .parse(text, Object.class));
        return parsed.evaluate(Map.of(), null, EvaluationContext.EMPTY);
    }

    public static Object parseLiteral(String text, Class<?> type) {
        String value = text == null ? "" : text.trim();
        if (value.equalsIgnoreCase("NULL")) {
            return null;
        }
        if (value.equalsIgnoreCase("TRUE")) {
            return Boolean.TRUE;
        }
        if (value.equalsIgnoreCase("FALSE")) {
            return Boolean.FALSE;
        }
        if (value.length() >= 2 && value.charAt(0) == '\'' && value.charAt(value.length() - 1) == '\'') {
            return value.substring(1, value.length() - 1).replace("''", "'");
        }
        try {
            if (value.contains(".") || value.contains("e") || value.contains("E")) {
                return new BigDecimal(value);
            }
            long parsed = Long.parseLong(value);
            if (type == Integer.class) {
                return (int) parsed;
            }
            if (type == Short.class) {
                return (short) parsed;
            }
            if (type == Byte.class) {
                return (byte) parsed;
            }
            return parsed;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid function literal: " + text);
        }
    }

    public static DefaultArgument parse(String text) {
        if (text == null || text.isBlank()) {
            return null;
        }
        return new DefaultArgument(text);
    }

    public static void invalidate() {
        COMPILED.clear();
    }
}
