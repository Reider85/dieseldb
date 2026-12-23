package diesel.expression;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;

public final class ExpressionParser {

    private static final String AT_POSITION_SUFFIX = " at position ";
    private static final String UNEXPECTED_TOKEN_PREFIX = "Unexpected token in ";

    private final Map<String, Class<?>> columnTypes;
    private final BiFunction<String, Class<?>, Object> literalParser;
    private final boolean functionsEnabled;
    private String input;
    private int position;
    private Class<?> columnType;

    public ExpressionParser(Map<String, Class<?>> columnTypes,
                            BiFunction<String, Class<?>, Object> literalParser) {
        this(columnTypes, literalParser, false);
    }

    public ExpressionParser(Map<String, Class<?>> columnTypes,
                            BiFunction<String, Class<?>, Object> literalParser,
                            boolean functionsEnabled) {
        this.columnTypes = columnTypes;
        this.literalParser = literalParser;
        this.functionsEnabled = functionsEnabled;
    }

    public Expression parse(String text, Class<?> targetType) {
        if (text == null || text.isBlank()) {
            throw new IllegalArgumentException("Empty " + contextLabel());
        }
        this.input = text.trim();
        this.position = 0;
        this.columnType = targetType;
        Expression expression = parseAdditive();
        skipWhitespace();
        if (position < input.length()) {
            throw new IllegalArgumentException(UNEXPECTED_TOKEN_PREFIX + contextLabel() + AT_POSITION_SUFFIX
                    + position + ": " + input.substring(position));
        }
        return expression;
    }

    private String contextLabel() {
        return functionsEnabled ? "DEFAULT expression" : "UPSERT SET expression";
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
            throw new IllegalArgumentException("Incomplete " + contextLabel());
        }
        char current = input.charAt(position);
        if (current == '(') {
            return parseParenthesized();
        }
        if (current == '+' || current == '-') {
            position++;
            return new ArithmeticExpression(current, new LiteralExpression(0), parsePrimary());
        }
        Expression simple = parseSimplePrimary(current);
        if (simple != null) {
            return simple;
        }
        throw new IllegalArgumentException(UNEXPECTED_TOKEN_PREFIX + contextLabel() + AT_POSITION_SUFFIX
                + position + ": " + input.substring(position));
    }

    private Expression parseParenthesized() {
        position++;
        Expression inner = parseAdditive();
        skipWhitespace();
        if (position >= input.length() || input.charAt(position) != ')') {
            throw new IllegalArgumentException("Missing ')' in " + contextLabel());
        }
        position++;
        return inner;
    }

    private Expression parseSimplePrimary(char current) {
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
            return parseIdentifierExpression();
        }
        return null;
    }

    private Expression parseIdentifierExpression() {
        String identifier = readIdentifier();
        skipWhitespace();
        if (functionsEnabled && position < input.length() && input.charAt(position) == '(') {
            return parseFunction(identifier);
        }
        Expression special = parseEnabledKeyword(identifier);
        if (special != null) {
            return special;
        }
        if (position < input.length() && input.charAt(position) == '.') {
            return parseQualifiedReference(identifier);
        }
        return new ColumnReference(resolveColumn(identifier));
    }

    private Expression parseEnabledKeyword(String identifier) {
        if (!functionsEnabled) {
            return null;
        }
        if (identifier.equalsIgnoreCase("CURRENT_USER")
                || identifier.equalsIgnoreCase("CURRENT_TIMESTAMP")
                || identifier.equalsIgnoreCase("CURRENT_TENANT")) {
            return new FunctionExpression(identifier, List.of(), columnType);
        }
        if (identifier.equalsIgnoreCase("NULL") || identifier.equalsIgnoreCase("TRUE")
                || identifier.equalsIgnoreCase("FALSE")) {
            return literal(identifier);
        }
        return null;
    }

    private Expression parseQualifiedReference(String identifier) {
        position++;
        skipWhitespace();
        String member = readIdentifier();
        if (identifier.equalsIgnoreCase("EXCLUDED")) {
            return new ExcludedReference(resolveColumn(member));
        }
        return new ColumnReference(resolveColumn(member));
    }

    private Expression parseFunction(String name) {
        position++;
        List<Expression> arguments = new ArrayList<>();
        skipWhitespace();
        if (position < input.length() && input.charAt(position) == ')') {
            position++;
            return new FunctionExpression(name, arguments, columnType);
        }
        while (true) {
            arguments.add(readFunctionArgument(name));
            skipWhitespace();
            if (position >= input.length()) {
                throw new IllegalArgumentException("Missing ')' in " + contextLabel());
            }
            char separator = input.charAt(position++);
            if (separator == ')') {
                return new FunctionExpression(name, arguments, columnType);
            }
            if (separator != ',') {
                throw new IllegalArgumentException(UNEXPECTED_TOKEN_PREFIX + contextLabel()
                        + AT_POSITION_SUFFIX + (position - 1) + ": " + input.substring(position - 1));
            }
        }
    }

    private Expression readFunctionArgument(String name) {
        if (name.equalsIgnoreCase("NEXTVAL") || name.equalsIgnoreCase("CURRVAL")) {
            return readSequenceName();
        }
        return parseAdditive();
    }

    private Expression readSequenceName() {
        skipWhitespace();
        if (position < input.length() && input.charAt(position) == '\'') {
            return new LiteralExpression(readStringToken().replace("''", "'"));
        }
        if (position < input.length() && input.charAt(position) == '"') {
            return new LiteralExpression(readQuotedIdentifier());
        }
        return new LiteralExpression(readIdentifier());
    }

    private String readStringToken() {
        int start = position++;
        while (position < input.length()) {
            char current = input.charAt(position);
            if (current == '\'') {
                if (position + 1 < input.length() && input.charAt(position + 1) == '\'') {
                    position += 2;
                    continue;
                }
                position++;
                return input.substring(start + 1, position - 1);
            }
            position++;
        }
        throw new IllegalArgumentException("Unterminated string literal in " + contextLabel());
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
        throw new IllegalArgumentException("Unterminated string literal in " + contextLabel());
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
        throw new IllegalArgumentException("Unterminated quoted identifier in " + contextLabel());
    }

    private String resolveColumn(String name) {
        for (String column : columnTypes.keySet()) {
            if (column.equalsIgnoreCase(name)) {
                return column;
            }
        }
        throw new IllegalArgumentException("Unknown column in " + contextLabel() + ": " + name);
    }

    private void skipWhitespace() {
        while (position < input.length() && Character.isWhitespace(input.charAt(position))) {
            position++;
        }
    }
}
