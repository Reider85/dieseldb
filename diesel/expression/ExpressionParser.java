package diesel.expression;

import java.util.Map;
import java.util.function.BiFunction;

public final class ExpressionParser {
    private final Map<String, Class<?>> columnTypes;
    private final BiFunction<String, Class<?>, Object> literalParser;
    private String input;
    private int position;
    private Class<?> columnType;

    public ExpressionParser(Map<String, Class<?>> columnTypes,
                            BiFunction<String, Class<?>, Object> literalParser) {
        this.columnTypes = columnTypes;
        this.literalParser = literalParser;
    }

    public Expression parse(String text, Class<?> targetType) {
        if (text == null || text.isBlank()) {
            throw new IllegalArgumentException("Empty UPSERT SET expression");
        }
        this.input = text.trim();
        this.position = 0;
        this.columnType = targetType;
        Expression expression = parseAdditive();
        skipWhitespace();
        if (position < input.length()) {
            throw new IllegalArgumentException("Unexpected token in UPSERT SET expression at position "
                    + position + ": " + input.substring(position));
        }
        return expression;
    }

    private Expression parseAdditive() {
        Expression left = parseMultiplicative();
        while (true) {
            skipWhitespace();
            if (position >= input.length()) {
                return left;
            }
            char operator = input.charAt(position);
            if (operator != '+' && operator != '-') {
                return left;
            }
            position++;
            left = new ArithmeticExpression(operator, left, parseMultiplicative());
        }
    }

    private Expression parseMultiplicative() {
        Expression left = parsePrimary();
        while (true) {
            skipWhitespace();
            if (position >= input.length()) {
                return left;
            }
            char operator = input.charAt(position);
            if (operator != '*' && operator != '/') {
                return left;
            }
            position++;
            left = new ArithmeticExpression(operator, left, parsePrimary());
        }
    }

    private Expression parsePrimary() {
        skipWhitespace();
        if (position >= input.length()) {
            throw new IllegalArgumentException("Incomplete UPSERT SET expression");
        }
        char current = input.charAt(position);
        if (current == '(') {
            position++;
            Expression inner = parseAdditive();
            skipWhitespace();
            if (position >= input.length() || input.charAt(position) != ')') {
                throw new IllegalArgumentException("Missing ')' in UPSERT SET expression");
            }
            position++;
            return inner;
        }
        if (current == '+' || current == '-') {
            position++;
            return new ArithmeticExpression(current, new LiteralExpression(0), parsePrimary());
        }
        if (current == '\'') {
            return literal(readStringLiteral());
        }
        if (Character.isDigit(current) || current == '.') {
            return literal(readNumber());
        }
        if (current == '"') {
            return new ColumnReference(resolveColumn(readQuotedIdentifier()));
        }
        if (Character.isLetter(current) || current == '_') {
            String identifier = readIdentifier();
            skipWhitespace();
            if (position < input.length() && input.charAt(position) == '.') {
                position++;
                skipWhitespace();
                String member = readIdentifier();
                if (identifier.equalsIgnoreCase("EXCLUDED")) {
                    return new ExcludedReference(resolveColumn(member));
                }
                return new ColumnReference(resolveColumn(member));
            }
            return new ColumnReference(resolveColumn(identifier));
        }
        throw new IllegalArgumentException("Unexpected token in UPSERT SET expression at position "
                + position + ": " + input.substring(position));
    }

    private Expression literal(String token) {
        return new LiteralExpression(literalParser.apply(token, columnType));
    }

    private String readStringLiteral() {
        int start = position++;
        while (position < input.length()) {
            char current = input.charAt(position);
            if (current == '\\' && position + 1 < input.length()) {
                position += 2;
                continue;
            }
            if (current == '\'') {
                if (position + 1 < input.length() && input.charAt(position + 1) == '\'') {
                    position += 2;
                    continue;
                }
                position++;
                return input.substring(start, position);
            }
            position++;
        }
        throw new IllegalArgumentException("Unterminated string literal in UPSERT SET expression");
    }

    private String readNumber() {
        int start = position++;
        while (position < input.length()) {
            char current = input.charAt(position);
            if (!(Character.isDigit(current) || current == '.' || current == 'e' || current == 'E'
                    || ((current == '+' || current == '-') && position > start
                    && (input.charAt(position - 1) == 'e' || input.charAt(position - 1) == 'E')))) {
                break;
            }
            position++;
        }
        return input.substring(start, position);
    }

    private String readIdentifier() {
        int start = position++;
        while (position < input.length()) {
            char current = input.charAt(position);
            if (!(Character.isLetterOrDigit(current) || current == '_' || current == '$')) {
                break;
            }
            position++;
        }
        return input.substring(start, position);
    }

    private String readQuotedIdentifier() {
        int start = ++position;
        while (position < input.length()) {
            if (input.charAt(position) == '"') {
                String identifier = input.substring(start, position);
                position++;
                return identifier;
            }
            position++;
        }
        throw new IllegalArgumentException("Unterminated quoted identifier in UPSERT SET expression");
    }

    private String resolveColumn(String name) {
        for (String column : columnTypes.keySet()) {
            if (column.equalsIgnoreCase(name)) {
                return column;
            }
        }
        throw new IllegalArgumentException("Unknown column in UPSERT SET expression: " + name);
    }

    private void skipWhitespace() {
        while (position < input.length() && Character.isWhitespace(input.charAt(position))) {
            position++;
        }
    }
}
