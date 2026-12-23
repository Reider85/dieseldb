package diesel.expression.sql;

import diesel.SequenceManager;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class SqlExpressionParser {


    private static final String FUNCTION_MONTH = "MONTH";
    private static final String FUNCTION_ROUND = "ROUND";
    private static final String FUNCTION_SUBSTR = "SUBSTR";

    private static final Pattern IDENT = Pattern.compile("[A-Za-z_][A-Za-z0-9_$]*");
    private static final Pattern TABLE_COLUMN = Pattern.compile("\\b([A-Za-z_][A-Za-z0-9_$]*)\\.([A-Za-z_][A-Za-z0-9_$]*)\\b");
    private static final Pattern NUMBER = Pattern.compile("-?[0-9]+(?:\\.[0-9]+)?");

    private final String text;
    private int pos;

    private SqlExpressionParser(String text) {
        this.text = text == null ? "" : text.trim();
    }

    public static SqlExpression parse(String expressionText) {
        SqlExpressionParser parser = new SqlExpressionParser(expressionText);
        SqlExpression result = parser.parseOr();
        parser.skipWhitespace();
        if (parser.pos < parser.text.length()) {
            throw new IllegalArgumentException("Cannot parse SQL expression: " + expressionText
                    + " (unexpected '" + parser.text.substring(parser.pos) + "')");
        }
        return result;
    }

    private SqlExpression parseOr() {
        SqlExpression left = parseAnd();
        while (keyword("OR")) {
            SqlExpression right = parseAnd();
            SqlExpression a = left;
            left = (row, ctx) -> threeValuedOr(a.evaluate(row, ctx), right.evaluate(row, ctx));
        }
        return left;
    }

    private SqlExpression parseAnd() {
        SqlExpression left = parseNot();
        while (keyword("AND")) {
            SqlExpression right = parseNot();
            SqlExpression a = left;
            left = (row, ctx) -> threeValuedAnd(a.evaluate(row, ctx), right.evaluate(row, ctx));
        }
        return left;
    }

    private SqlExpression parseNot() {
        if (keyword("NOT")) {
            SqlExpression inner = parseNot();
            return (row, ctx) -> {
                Object value = inner.evaluate(row, ctx);
                return value == null ? null : !truth(value);
            };
        }
        return parseComparison();
    }

    private SqlExpression parseComparison() {
        SqlExpression left = parseAdditive();
        skipWhitespace();
        SqlExpression isNull = parseIsNull(left);
        if (isNull != null) {
            return isNull;
        }
        int save = pos;
        boolean isNegated = keyword("NOT");
        SqlExpression in = parseIn(left, isNegated);
        if (in != null) {
            return in;
        }
        SqlExpression like = parseLike(left, isNegated);
        if (like != null) {
            return like;
        }
        pos = save;
        SqlExpression between = parseBetween(left);
        if (between != null) {
            return between;
        }
        pos = save;
        return parseRelational(left);
    }

    private SqlExpression parseIsNull(SqlExpression left) {
        if (!keyword("IS")) {
            return null;
        }
        boolean negated = keyword("NOT");
        if (!keyword("NULL")) {
            throw new IllegalArgumentException("Expected NULL after IS in: " + text);
        }
        SqlExpression a = left;
        return (row, ctx) -> {
            boolean isNull = a.evaluate(row, ctx) == null;
            return negated != isNull;
        };
    }

    private SqlExpression parseIn(SqlExpression left, boolean isNegated) {
        if (!keyword("IN")) {
            return null;
        }
        List<SqlExpression> values = parseExpressionList();
        SqlExpression a = left;
        return (row, ctx) -> {
            Object value = a.evaluate(row, ctx);
            if (value == null) {
                return null;
            }
            return isNegated != containsValue(values, value, row, ctx);
        };
    }

    private static boolean containsValue(List<SqlExpression> values, Object value,
                                         Map<String, Object> row, SqlEvalContext ctx) {
        for (SqlExpression item : values) {
            Object candidate = item.evaluate(row, ctx);
            if (candidate != null && compare(value, candidate) == 0) {
                return true;
            }
        }
        return false;
    }

    private SqlExpression parseLike(SqlExpression left, boolean isNegated) {
        if (!keyword("LIKE")) {
            return null;
        }
        SqlExpression pattern = parseAdditive();
        SqlExpression a = left;
        return (row, ctx) -> {
            Object value = a.evaluate(row, ctx);
            Object p = pattern.evaluate(row, ctx);
            if (value == null || p == null) {
                return null;
            }
            boolean matched = like(value.toString(), p.toString());
            return isNegated != matched;
        };
    }

    private SqlExpression parseBetween(SqlExpression left) {
        if (!keyword("BETWEEN")) {
            return null;
        }
        int lowStart = pos;
        int lowEnd = findKeyword(lowStart, "AND");
        if (lowEnd < 0) {
            throw new IllegalArgumentException("BETWEEN without AND in: " + text);
        }
        SqlExpression low = new SqlExpressionParser(text.substring(lowStart, lowEnd)).parseOr();
        pos = lowEnd;
        keyword("AND");
        SqlExpression high = parseAdditive();
        SqlExpression a = left;
        return (row, ctx) -> {
            Object value = a.evaluate(row, ctx);
            Object lo = low.evaluate(row, ctx);
            Object hi = high.evaluate(row, ctx);
            if (value == null || lo == null || hi == null) {
                return null;
            }
            return compare(value, lo) >= 0 && compare(value, hi) <= 0;
        };
    }

    private SqlExpression parseRelational(SqlExpression left) {
        skipWhitespace();
        String op = null;
        for (String candidate : List.of("<=", ">=", "<>", "!=", "=", "<", ">")) {
            if (text.startsWith(candidate, pos)) {
                op = candidate;
                pos += candidate.length();
                break;
            }
        }
        if (op == null) {
            return left;
        }
        final String comparison = op;
        SqlExpression right = parseAdditive();
        SqlExpression a = left;
        return (row, ctx) -> {
            Object x = a.evaluate(row, ctx);
            Object y = right.evaluate(row, ctx);
            if (x == null || y == null) {
                return null;
            }
            return compareByOperator(comparison, compare(x, y));
        };
    }

    private static boolean compareByOperator(String comparison, int c) {
        if ("=".equals(comparison)) {
            return c == 0;
        }
        if ("<>".equals(comparison) || "!=".equals(comparison)) {
            return c != 0;
        }
        if ("<".equals(comparison)) {
            return c < 0;
        }
        if ("<=".equals(comparison)) {
            return c <= 0;
        }
        if (">".equals(comparison)) {
            return c > 0;
        }
        return ">=".equals(comparison) && c >= 0;
    }

    private List<SqlExpression> parseExpressionList() {
        skipWhitespace();
        expect("(");
        List<SqlExpression> result = new ArrayList<>();
        skipWhitespace();
        if (consume(")")) {
            return result;
        }
        while (true) {
            result.add(parseOr());
            skipWhitespace();
            if (consume(",")) {
                continue;
            }
            expect(")");
            return result;
        }
    }

    private SqlExpression parseAdditive() {
        SqlExpression left = parseMultiplicative();
        while (true) {
            skipWhitespace();
            if (pos >= text.length()) {
                return left;
            }
            char c = text.charAt(pos);
            if (c != '+' && c != '-') {
                return left;
            }
            pos++;
            SqlExpression right = parseMultiplicative();
            SqlExpression a = left;
            boolean add = c == '+';
            left = (row, ctx) -> arithmetic(a.evaluate(row, ctx), right.evaluate(row, ctx), add);
        }
    }

    private SqlExpression parseMultiplicative() {
        SqlExpression left = parseUnary();
        while (true) {
            skipWhitespace();
            if (pos >= text.length()) {
                return left;
            }
            char c = text.charAt(pos);
            if (c != '*' && c != '/') {
                return left;
            }
            pos++;
            SqlExpression right = parseUnary();
            SqlExpression a = left;
            boolean multiply = c == '*';
            left = (row, ctx) -> multiply(a.evaluate(row, ctx), right.evaluate(row, ctx), multiply);
        }
    }

    private SqlExpression parseUnary() {
        skipWhitespace();
        if (pos < text.length() && text.charAt(pos) == '-') {
            pos++;
            SqlExpression inner = parseUnary();
            return (row, ctx) -> arithmetic(BigDecimal.ZERO, inner.evaluate(row, ctx), false);
        }
        if (pos < text.length() && text.charAt(pos) == '+') {
            pos++;
            return parseUnary();
        }
        return parsePrimary();
    }

    private SqlExpression parsePrimary() {
        skipWhitespace();
        if (pos >= text.length()) {
            throw new IllegalArgumentException("Unexpected end of SQL expression: " + text);
        }
        if (consume("(")) {
            SqlExpression inner = parseOr();
            skipWhitespace();
            expect(")");
            return inner;
        }
        SqlExpression keywordExpr = parseKeywordPrimary();
        if (keywordExpr != null) {
            return keywordExpr;
        }
        SqlExpression literal = parseLiteralPrimary();
        if (literal != null) {
            return literal;
        }
        return parseIdentifierPrimary();
    }

    private SqlExpression parseKeywordPrimary() {
        SqlExpression simple = parseSimpleKeywordPrimary();
        if (simple != null) {
            return simple;
        }
        return parseSpecialKeywordPrimary();
    }

    private SqlExpression parseSimpleKeywordPrimary() {
        if (keyword("NULL")) {
            return (row, ctx) -> null;
        }
        if (keyword("TRUE")) {
            return (row, ctx) -> Boolean.TRUE;
        }
        if (keyword("FALSE")) {
            return (row, ctx) -> Boolean.FALSE;
        }
        if (keyword("CASE")) {
            return parseCase();
        }
        if (keyword("NOT")) {
            return parseNotPrimary();
        }
        return null;
    }

    private SqlExpression parseNotPrimary() {
        SqlExpression inner = parsePrimary();
        return (row, ctx) -> {
            Object value = inner.evaluate(row, ctx);
            return value == null ? null : !truth(value);
        };
    }

    private SqlExpression parseSpecialKeywordPrimary() {
        if (keyword("EXISTS")) {
            return parseExists();
        }
        if (keyword("DATE")) {
            return parseDateLiteral();
        }
        if (keyword("INTERVAL")) {
            return parseIntervalLiteral();
        }
        if (keyword("EXTRACT")) {
            return parseExtract();
        }
        return null;
    }

    private SqlExpression parseExists() {
        skipWhitespace();
        expect("(");
        int start = pos;
        int end = findMatchingParen(start);
        String subquery = text.substring(start, end).trim();
        pos = end + 1;
        return (row, ctx) -> exists(subquery, row, ctx);
    }

    private SqlExpression parseDateLiteral() {
        skipWhitespace();
        String literal = readQuoted();
        LocalDate date = LocalDate.parse(literal);
        return (row, ctx) -> date;
    }

    private SqlExpression parseIntervalLiteral() {
        skipWhitespace();
        String amount = readQuoted();
        skipWhitespace();
        String unit = readIdentifier();
        return (row, ctx) -> interval(amount, unit);
    }

    private SqlExpression parseExtract() {
        skipWhitespace();
        expect("(");
        String field = readIdentifier().toUpperCase(Locale.ROOT);
        skipWhitespace();
        keyword("FROM");
        int start = pos;
        int end = findKeyword(start, ")");
        SqlExpression value = new SqlExpressionParser(text.substring(start, end)).parseOr();
        pos = end;
        expect(")");
        return (row, ctx) -> extract(value.evaluate(row, ctx), field);
    }

    private SqlExpression parseLiteralPrimary() {
        char c = text.charAt(pos);
        if (c == '\'') {
            String literal = readQuoted();
            return (row, ctx) -> literal;
        }
        Matcher number = NUMBER.matcher(text).region(pos, text.length());
        if (number.lookingAt()) {
            String raw = number.group();
            pos = number.end();
            BigDecimal value = new BigDecimal(raw);
            return (row, ctx) -> value.stripTrailingZeros();
        }
        return null;
    }

    private SqlExpression parseIdentifierPrimary() {
        Matcher ident = IDENT.matcher(text).region(pos, text.length());
        if (!ident.lookingAt()) {
            throw new IllegalArgumentException("Unexpected token in SQL expression: " + text.substring(pos));
        }
        String name = ident.group();
        pos = ident.end();
        skipWhitespace();
        if (pos < text.length() && text.charAt(pos) == '(') {
            return parseFunction(name);
        }
        return column(readQualifiedName(name));
    }

    private String readQualifiedName(String first) {
        skipWhitespace();
        if (pos + 1 < text.length() && text.charAt(pos) == '.') {
            int dot = pos;
            Matcher second = IDENT.matcher(text).region(dot + 1, text.length());
            if (second.lookingAt()) {
                pos = second.end();
                return first + "." + second.group();
            }
        }
        return first;
    }

    private SqlExpression parseCase() {
        List<SqlExpression> conditions = new ArrayList<>();
        List<SqlExpression> values = new ArrayList<>();
        SqlExpression elseValue = null;
        while (true) {
            skipWhitespace();
            if (keyword("WHEN")) {
                parseCaseWhen(conditions, values);
                continue;
            }
            if (keyword("ELSE")) {
                elseValue = parseCaseElse();
                continue;
            }
            if (keyword("END")) {
                break;
            }
            throw new IllegalArgumentException("Invalid CASE expression: " + text);
        }
        List<SqlExpression> c = List.copyOf(conditions);
        List<SqlExpression> v = List.copyOf(values);
        SqlExpression fallback = elseValue;
        return (row, ctx) -> evaluateCase(c, v, fallback, row, ctx);
    }

    private void parseCaseWhen(List<SqlExpression> conditions, List<SqlExpression> values) {
        int condEnd = findKeyword(pos, "THEN");
        if (condEnd < 0) {
            throw new IllegalArgumentException("CASE WHEN without THEN: " + text);
        }
        conditions.add(new SqlExpressionParser(text.substring(pos, condEnd)).parseOr());
        pos = condEnd;
        keyword("THEN");
        int valueEnd = findAnyKeyword(pos, "WHEN", "ELSE", "END");
        if (valueEnd < 0) {
            throw new IllegalArgumentException("CASE THEN without END: " + text);
        }
        values.add(new SqlExpressionParser(text.substring(pos, valueEnd)).parseOr());
        pos = valueEnd;
    }

    private SqlExpression parseCaseElse() {
        int elseEnd = findKeyword(pos, "END");
        if (elseEnd < 0) {
            throw new IllegalArgumentException("CASE ELSE without END: " + text);
        }
        SqlExpression result = new SqlExpressionParser(text.substring(pos, elseEnd)).parseOr();
        pos = elseEnd;
        return result;
    }

    private static Object evaluateCase(List<SqlExpression> conditions, List<SqlExpression> values,
                                       SqlExpression fallback, Map<String, Object> row, SqlEvalContext ctx) {
        for (int i = 0; i < conditions.size(); i++) {
            Object condition = conditions.get(i).evaluate(row, ctx);
            if (condition != null && truth(condition)) {
                return values.get(i).evaluate(row, ctx);
            }
        }
        return fallback == null ? null : fallback.evaluate(row, ctx);
    }

    private SqlExpression parseFunction(String name) {
        expect("(");
        List<String> argTexts = splitFunctionArgs();
        List<SqlExpression> args = new ArrayList<>();
        for (String arg : argTexts) {
            args.add(new SqlExpressionParser(arg).parseOr());
        }
        String upper = name.toUpperCase(Locale.ROOT);
        if (isAggregateFunction(upper)) {
            String argName = argTexts.isEmpty() ? "*" : argTexts.get(0);
            String key = upper + "(" + argName + ")";
            return (row, ctx) -> resolve(row, ctx, key);
        }
        return (row, ctx) -> {
            Object[] values = new Object[args.size()];
            for (int i = 0; i < args.size(); i++) {
                values[i] = args.get(i).evaluate(row, ctx);
            }
            return applyFunction(upper, values, argTexts, row, ctx);
        };
    }

    private List<String> splitFunctionArgs() {
        List<String> argTexts = new ArrayList<>();
        int start = pos;
        int depth = 0;
        boolean quoted = false;
        for (int i = pos; i <= text.length(); i++) {
            if (i == text.length()) {
                throw new IllegalArgumentException("Unterminated function call: " + text);
            }
            char ch = text.charAt(i);
            if (ch == '\'') {
                quoted = !quoted;
            }
            if (quoted) {
                continue;
            }
            if (ch == '(') {
                depth++;
            } else if (ch == ')') {
                if (depth == 0) {
                    argTexts.add(text.substring(start, i).trim());
                    pos = i + 1;
                    break;
                }
                depth--;
            } else if (ch == ',' && depth == 0) {
                argTexts.add(text.substring(start, i).trim());
                start = i + 1;
            }
        }
        return argTexts;
    }

    private static boolean isAggregateFunction(String upper) {
        return upper.equals("SUM") || upper.equals("AVG") || upper.equals("COUNT")
                || upper.equals("MIN") || upper.equals("MAX");
    }

    private Object applyFunction(String name, Object[] args, List<String> argTexts,
                                 Map<String, Object> row, SqlEvalContext ctx) {
        if (isNumericFunction(name)) {
            return applyNumericFunction(name, args);
        }
        if (isStringFunction(name)) {
            return applyStringFunction(name, args);
        }
        if ("COALESCE".equals(name)) {
            return coalesce(args);
        }
        if ("NULLIF".equals(name)) {
            return nullIf(args);
        }
        if ("YEAR".equals(name) || FUNCTION_MONTH.equals(name) || "DAY".equals(name)) {
            return extract(args.length == 0 ? null : args[0], name);
        }
        if ("NEXTVAL".equals(name) || "CURRVAL".equals(name)) {
            return sequenceFunction(name, args, argTexts, ctx);
        }
        return resolve(row, ctx, name + "(" + (argTexts.isEmpty() ? "*" : argTexts.get(0)) + ")");
    }

    private static boolean isNumericFunction(String name) {
        return FUNCTION_ROUND.equals(name) || "ABS".equals(name);
    }

    private static boolean isStringFunction(String name) {
        return FUNCTION_SUBSTR.equals(name) || "SUBSTRING".equals(name)
                || "TRIM".equals(name) || "LOWER".equals(name) || "UPPER".equals(name);
    }

    private static Object applyNumericFunction(String name, Object[] args) {
        if (FUNCTION_ROUND.equals(name)) {
            if (args.length < 1 || args[0] == null) {
                return null;
            }
            int scale = args.length > 1 && args[1] instanceof Number n ? n.intValue() : 2;
            return decimal(args[0]).setScale(scale, RoundingMode.HALF_UP);
        }
        return args.length == 0 || args[0] == null ? null : decimal(args[0]).abs();
    }

    private static Object applyStringFunction(String name, Object[] args) {
        if (FUNCTION_SUBSTR.equals(name) || "SUBSTRING".equals(name)) {
            return substring(args);
        }
        if (args.length == 0 || args[0] == null) {
            return null;
        }
        if ("TRIM".equals(name)) {
            return args[0].toString().trim();
        }
        if ("LOWER".equals(name)) {
            return args[0].toString().toLowerCase(Locale.ROOT);
        }
        return "UPPER".equals(name) ? args[0].toString().toUpperCase(Locale.ROOT) : null;
    }

    private static Object substring(Object[] args) {
        if (args.length < 1 || args[0] == null) {
            return null;
        }
        int start = args.length > 1 && args[1] instanceof Number n ? n.intValue() : 1;
        int length = args.length > 2 && args[2] instanceof Number n ? n.intValue() : -1;
        String s = args[0].toString();
        int from = Math.max(0, start - 1);
        int to = length < 0 ? s.length() : Math.min(s.length(), from + length);
        return from > s.length() ? "" : s.substring(from, Math.max(from, to));
    }

    private static Object coalesce(Object[] args) {
        for (Object value : args) {
            if (value != null) {
                return value;
            }
        }
        return null;
    }

    private static Object nullIf(Object[] args) {
        if (args.length < 2) {
            return null;
        }
        if (args[0] == null || args[1] == null) {
            return args[0];
        }
        return compare(args[0], args[1]) == 0 ? null : args[0];
    }

    private static Object sequenceFunction(String name, Object[] args, List<String> argTexts, SqlEvalContext ctx) {
        if (ctx.database() == null) {
            return null;
        }
        String sequenceName = sequenceName(args, argTexts);
        if (sequenceName == null || sequenceName.isEmpty()) {
            return null;
        }
        SequenceManager manager = ctx.database().getSequenceManager();
        return "CURRVAL".equals(name)
                ? manager.currVal(sequenceName) : manager.nextVal(sequenceName);
    }

    private static String sequenceName(Object[] args, List<String> argTexts) {
        if (args.length > 0 && args[0] != null) {
            return args[0].toString();
        }
        if (argTexts.isEmpty()) {
            return null;
        }
        String text = argTexts.get(0).trim();
        if (text.length() >= 2 && text.startsWith("'") && text.endsWith("'")) {
            return text.substring(1, text.length() - 1).replace("''", "'");
        }
        if (text.length() >= 2 && text.startsWith("\"") && text.endsWith("\"")) {
            return text.substring(1, text.length() - 1);
        }
        return text;
    }

    private static SqlExpression column(String name) {
        return (row, ctx) -> resolve(row, ctx, name);
    }

    private static Object resolve(Map<String, Object> row, SqlEvalContext ctx, String name) {
        if (row == null) {
            return null;
        }
        Map.Entry<String, Object> match = findEntry(row, name);
        if (match != null) {
            return match.getValue();
        }
        int dot = name.lastIndexOf('.');
        if (dot >= 0) {
            match = resolveQualified(row, ctx, name, dot);
            if (match != null) {
                return match.getValue();
            }
        }
        String upper = name.toUpperCase(Locale.ROOT);
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey().toUpperCase(Locale.ROOT).endsWith("." + upper)) {
                return entry.getValue();
            }
        }
        return null;
    }

    private static Map.Entry<String, Object> findEntry(Map<String, Object> row, String key) {
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(key)) {
                return entry;
            }
        }
        return null;
    }

    private static Map.Entry<String, Object> resolveQualified(Map<String, Object> row, SqlEvalContext ctx,
                                                              String name, int dot) {
        String suffix = name.substring(dot + 1);
        Map.Entry<String, Object> match = findEntry(row, suffix);
        if (match != null) {
            return match;
        }
        if (ctx != null && ctx.tableAliases() != null) {
            String table = ctx.tableAliases().get(name.substring(0, dot).toUpperCase(Locale.ROOT));
            if (table != null) {
                return findEntry(row, table + "." + suffix);
            }
        }
        return null;
    }

    private static Object extract(Object value, String field) {
        if (value == null) {
            return null;
        }
        LocalDate date = toLocalDate(value);
        return switch (field) {
            case "YEAR" -> (long) date.getYear();
            case FUNCTION_MONTH -> (long) date.getMonthValue();
            case "DAY" -> (long) date.getDayOfMonth();
            default -> throw new IllegalArgumentException("Unsupported EXTRACT field: " + field);
        };
    }

    private static LocalDate toLocalDate(Object value) {
        if (value instanceof LocalDate d) {
            return d;
        }
        if (value instanceof LocalDateTime dt) {
            return dt.toLocalDate();
        }
        return LocalDate.parse(value.toString());
    }

    private static IntervalValue interval(String amount, String unit) {
        long n = Long.parseLong(amount.trim());
        return switch (unit.toUpperCase(Locale.ROOT)) {
            case "DAY", "D" -> new IntervalValue(0, n);
            case "WEEK", "W" -> new IntervalValue(0, n * 7);
            case FUNCTION_MONTH, "MON", "M" -> new IntervalValue(n, 0);
            case "YEAR", "Y" -> new IntervalValue(n * 12, 0);
            default -> throw new IllegalArgumentException("Unsupported INTERVAL unit: " + unit);
        };
    }

    private record IntervalValue(long months, long days) {
    }

    private static Object multiply(Object left, Object right, boolean multiply) {
        if (left == null || right == null) {
            return null;
        }
        if (left instanceof Number && right instanceof Number) {
            BigDecimal result = decimal(left).multiply(decimal(right));
            return multiply ? result.stripTrailingZeros() : result;
        }
        return arithmetic(left, right, multiply, !multiply);
    }

    private static Object arithmetic(Object left, Object right, boolean add) {
        return arithmetic(left, right, add, false);
    }

    private static Object arithmetic(Object left, Object right, boolean add, boolean divide) {
        if (left == null || right == null) {
            return null;
        }
        if (left instanceof IntervalValue interval && right instanceof LocalDate date) {
            return date.plusMonths(interval.months()).plusDays(add ? interval.days() : -interval.days());
        }
        if (right instanceof IntervalValue interval) {
            Object intervalResult = addRightInterval(left, interval, add);
            if (intervalResult != null) {
                return intervalResult;
            }
        }
        BigDecimal a = decimal(left);
        BigDecimal b = decimal(right);
        if (divide) {
            return divideDecimals(a, b);
        }
        BigDecimal result = add ? a.add(b) : a.subtract(b);
        return result.stripTrailingZeros();
    }

    private static BigDecimal divideDecimals(BigDecimal a, BigDecimal b) {
        if (b.compareTo(BigDecimal.ZERO) == 0) {
            return null;
        }
        return a.divide(b, 8, RoundingMode.HALF_UP);
    }

    private static Object addRightInterval(Object left, IntervalValue interval, boolean add) {
        long months = add ? interval.months() : -interval.months();
        long days = add ? interval.days() : -interval.days();
        if (left instanceof LocalDate date) {
            return date.plusMonths(months).plusDays(days);
        }
        if (left instanceof String s && isIsoDate(s)) {
            return LocalDate.parse(s).plusMonths(months).plusDays(days).toString();
        }
        if (left instanceof LocalDateTime dateTime) {
            return dateTime.plusMonths(months).plusDays(days);
        }
        return null;
    }

    private static boolean isIsoDate(String value) {
        if (value.length() != 10) {
            return false;
        }
        try {
            LocalDate.parse(value);
            return true;
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static BigDecimal decimal(Object value) {
        if (value instanceof BigDecimal bd) {
            return bd;
        }
        if (value instanceof Number n) {
            return new BigDecimal(n.toString());
        }
        return new BigDecimal(value.toString());
    }

    private static int compare(Object a, Object b) {
        if (a instanceof Number || b instanceof Number) {
            return decimal(a).compareTo(decimal(b));
        }
        if (a instanceof LocalDate || b instanceof LocalDate) {
            return a.toString().compareTo(b.toString());
        }
        return a.toString().compareTo(b.toString());
    }

    private static boolean truth(Object value) {
        if (value instanceof Boolean b) {
            return b;
        }
        if (value instanceof Number n) {
            return n.doubleValue() != 0;
        }
        return Boolean.parseBoolean(value.toString());
    }

    private static Object threeValuedOr(Object a, Object b) {
        if ((a != null && truth(a)) || (b != null && truth(b))) {
            return true;
        }
        if (a == null || b == null) {
            return null;
        }
        return false;
    }

    private static Object threeValuedAnd(Object a, Object b) {
        if ((a != null && !truth(a)) || (b != null && !truth(b))) {
            return false;
        }
        if (a == null || b == null) {
            return null;
        }
        return true;
    }

    public static boolean like(String value, String pattern) {
        StringBuilder regex = new StringBuilder("^");
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (c == '%') {
                regex.append(".*");
            } else if (c == '_') {
                regex.append(".");
            } else {
                regex.append(Pattern.quote(String.valueOf(c)));
            }
        }
        regex.append("$");
        return Pattern.compile(regex.toString(), Pattern.DOTALL).matcher(value).matches();
    }

    private static Object exists(String subquery, Map<String, Object> row, SqlEvalContext ctx) {
        if (ctx == null || ctx.database() == null) {
            return 0L;
        }
        String substituted = substitute(subquery, row, ctx);
        Object result = ctx.database().executeQuery(substituted, ctx.transactionId());
        if (result instanceof List<?> rows && !rows.isEmpty()) {
            return 1L;
        }
        return 0L;
    }

    private static String substitute(String sql, Map<String, Object> row, SqlEvalContext ctx) {
        Matcher matcher = TABLE_COLUMN.matcher(sql);
        StringBuilder out = new StringBuilder();
        while (matcher.find()) {
            Object value = resolveTableColumn(row, ctx, matcher.group(1), matcher.group(2));
            String replacement = value == null ? "NULL" : literal(value);
            matcher.appendReplacement(out, Matcher.quoteReplacement(replacement));
        }
        matcher.appendTail(out);
        return substituteBareIdentifiers(out.toString(), row, ctx);
    }

    private static Object resolveTableColumn(Map<String, Object> row, SqlEvalContext ctx,
                                             String prefix, String column) {
        Object value = null;
        String table = ctx.tableAliases() == null ? null : ctx.tableAliases().get(prefix.toUpperCase(Locale.ROOT));
        if (table != null) {
            value = row.get(table + "." + column);
        }
        if (value == null) {
            value = resolve(row, ctx, prefix + "." + column);
        }
        if (value == null) {
            value = resolve(row, ctx, column);
        }
        return value;
    }

    private static String substituteBareIdentifiers(String substituted, Map<String, Object> row, SqlEvalContext ctx) {
        Matcher bare = IDENT.matcher(substituted);
        StringBuilder bareOut = new StringBuilder();
        int last = 0;
        while (bare.find()) {
            String name = bare.group();
            int start = bare.start();
            if (isSubstitutionKeywordOrDotted(substituted, name, start, bare.end())) {
                continue;
            }
            Object value = resolve(row, ctx, name);
            if (value != null) {
                bareOut.append(substituted, last, start).append(literal(value));
                last = bare.end();
            }
        }
        bareOut.append(substituted.substring(last));
        return bareOut.toString();
    }

    private static boolean isSubstitutionKeywordOrDotted(String sql, String name, int start, int end) {
        boolean dotted = start > 0 && sql.charAt(start - 1) == '.';
        boolean followedByDot = end < sql.length() && sql.charAt(end) == '.';
        return dotted || followedByDot || name.equalsIgnoreCase("SELECT") || name.equalsIgnoreCase("FROM")
                || name.equalsIgnoreCase("WHERE") || name.equalsIgnoreCase("AND") || name.equalsIgnoreCase("OR");
    }

    private static String literal(Object value) {
        if (value == null) {
            return "NULL";
        }
        if (value instanceof Number || value instanceof Boolean) {
            return value.toString();
        }
        return "'" + value.toString().replace("'", "''") + "'";
    }

    private boolean keyword(String word) {
        skipWhitespace();
        Matcher matcher = Pattern.compile("(?i)\\b" + Pattern.quote(word) + "\\b")
                .matcher(text).region(pos, text.length());
        if (matcher.lookingAt()) {
            pos = matcher.end();
            return true;
        }
        return false;
    }

    private void skipWhitespace() {
        while (pos < text.length() && Character.isWhitespace(text.charAt(pos))) {
            pos++;
        }
    }

    private boolean consume(String token) {
        skipWhitespace();
        if (text.startsWith(token, pos)) {
            pos += token.length();
            return true;
        }
        return false;
    }

    private void expect(String token) {
        if (!consume(token)) {
            throw new IllegalArgumentException("Expected '" + token + "' in: " + text);
        }
    }

    private String readQuoted() {
        skipWhitespace();
        if (pos >= text.length() || text.charAt(pos) != '\'') {
            throw new IllegalArgumentException("Expected quoted literal in: " + text);
        }
        pos++;
        StringBuilder value = new StringBuilder();
        while (pos < text.length()) {
            char c = text.charAt(pos++);
            if (c == '\'') {
                if (pos < text.length() && text.charAt(pos) == '\'') {
                    value.append('\'');
                    pos++;
                    continue;
                }
                return value.toString();
            }
            value.append(c);
        }
        throw new IllegalArgumentException("Unterminated literal in: " + text);
    }

    private String readIdentifier() {
        skipWhitespace();
        Matcher matcher = IDENT.matcher(text).region(pos, text.length());
        if (!matcher.lookingAt()) {
            throw new IllegalArgumentException("Expected identifier in: " + text);
        }
        pos = matcher.end();
        return matcher.group();
    }

    private int findKeyword(int from, String word) {
        return findAnyKeyword(from, word);
    }

    private int findAnyKeyword(int from, String... words) {
        int depth = 0;
        boolean quoted = false;
        for (int i = from; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '\'') {
                quoted = !quoted;
            }
            if (quoted) {
                continue;
            }
            if (c == '(') {
                depth++;
                continue;
            }
            if (c == ')') {
                if (depth == 0) {
                    return i;
                }
                depth--;
                continue;
            }
            if (depth != 0) {
                continue;
            }
            for (String word : words) {
                Matcher matcher = Pattern.compile("(?i)\\b" + Pattern.quote(word) + "\\b")
                        .matcher(text).region(i, text.length());
                if (matcher.lookingAt()) {
                    return i;
                }
            }
        }
        return -1;
    }

    private int findMatchingParen(int from) {
        int depth = 0;
        boolean quoted = false;
        for (int i = from; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '\'') {
                quoted = !quoted;
            }
            if (quoted) {
                continue;
            }
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                if (depth == 0) {
                    return i;
                }
                depth--;
            }
        }
        throw new IllegalArgumentException("Unbalanced parentheses in: " + text);
    }

    public static String foldConstant(String expressionText) {
        Object value = parse(expressionText).evaluate(Map.of(), SqlEvalContext.none());
        if (value == null) {
            return "NULL";
        }
        if (value instanceof BigDecimal bd) {
            return bd.stripTrailingZeros().toPlainString();
        }
        if (value instanceof Number n) {
            return new BigDecimal(n.toString()).stripTrailingZeros().toPlainString();
        }
        if (value instanceof LocalDate) {
            return "'" + value + "'";
        }
        if (value instanceof IntervalValue interval) {
            return "'" + interval.days() + " days'";
        }
        return "'" + value + "'";
    }

    public static boolean containsColumnReference(String expressionText) {
        Matcher matcher = IDENT.matcher(expressionText);
        while (matcher.find()) {
            String word = matcher.group().toUpperCase(Locale.ROOT);
            if (List.of("AND", "OR", "NOT", "WHEN", "THEN", "ELSE", "END", "IS", "NULL", "LIKE",
                    "IN", "BETWEEN", "CASE", "EXTRACT", "YEAR", FUNCTION_MONTH, "DAY", "FROM", "INTERVAL",
                    "SUM", "AVG", "COUNT", "MIN", "MAX", FUNCTION_ROUND, FUNCTION_SUBSTR, "TRUE", "FALSE").contains(word)) {
                continue;
            }
            int end = matcher.end();
            if (end < expressionText.length() && expressionText.charAt(end) == '(') {
                continue;
            }
            return true;
        }
        return false;
    }

    public static String normalizeNumber(Object value) {
        if (value instanceof BigDecimal bd) {
            return bd.setScale(2, RoundingMode.HALF_UP).toPlainString();
        }
        if (value instanceof Number n) {
            return new BigDecimal(n.toString()).setScale(2, RoundingMode.HALF_UP).toPlainString();
        }
        return value == null ? "NULL" : value.toString();
    }

    public static long daysBetween(LocalDate start, LocalDate end) {
        return ChronoUnit.DAYS.between(start, end);
    }
}
