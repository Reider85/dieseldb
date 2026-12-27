package diesel.expression.sql;

import diesel.SqlKeywords;
import java.util.ArrayList;
import java.util.concurrent.ConcurrentHashMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class CanonicalSqlRewriter {

    private static final Pattern DATE_LITERAL = Pattern.compile("(?i)\\bDATE\\s+'([^']*)'");
    private static final Pattern IDENT = Pattern.compile("[A-Za-z_][A-Za-z0-9_$]*");
    private static final Pattern NUMBER_ARITHMETIC = Pattern.compile(
            "(?i)(<=|>=|<>|!=|=|<|>)\\s*([0-9]+(?:\\.[0-9]+)?(?:\\s*[-+*/]\\s*[0-9]+(?:\\.[0-9]+)?)+)");
    private static final Pattern AGGREGATE = Pattern.compile("(?i)\\b(SUM|AVG|COUNT|MIN|MAX)\\s*\\(");
    private static final Pattern EXTRACT = Pattern.compile(
            "(?i)\\bEXTRACT\\s*\\(\\s*(YEAR|MONTH|DAY)\\s+FROM\\s+");
    private static final Pattern CASE_START = Pattern.compile("(?i)\\bCASE\\b");
    private static final Pattern EXISTS_START = Pattern.compile("(?i)\\b(EXISTS|NOT\\s+EXISTS)\\s*\\(");
    private static final Pattern INTERVAL_TAIL = Pattern.compile(
            "(?i)\\s*([-+])\\s*INTERVAL\\s+'([^']*)'\\s*(DAY|WEEK|MONTH|YEAR)\\b");

    private static final Map<String, Class<?>> MARKER_TYPES = new ConcurrentHashMap<>();
    private static final Map<String, String> TABLE_PREFIXES = Map.of(
            "PS_", "PARTSUPP", "L_", "LINEITEM", "O_", "ORDERS", "C_", "CUSTOMER",
            "P_", "PART", "S_", "SUPPLIER", "N_", "NATION", "R_", "REGION");

    private final List<SqlMarker> markers = new ArrayList<>();
    private final List<String> hiddenAggregates = new ArrayList<>();
    private final Map<String, String> markerCache = new HashMap<>();
    private int counter = 1;

    private CanonicalSqlRewriter() {
    }

    public static java.util.Set<String> markerKeys() {
        return java.util.Set.copyOf(MARKER_TYPES.keySet());
    }

    public static Class<?> markerTypeByKey(String key) {
        return MARKER_TYPES.getOrDefault(key, Object.class);
    }

    public static Class<?> markerType(String expressionText) {
        String upper = expressionText.toUpperCase(Locale.ROOT);
        if (upper.startsWith("EXISTS") || upper.contains("YEAR(") || upper.contains("MONTH(")
                || upper.contains("DAY(") || upper.contains("COUNT(")) {
            return Long.class;
        }
        if (upper.contains("SUBSTR") || upper.contains("LOWER(") || upper.contains("UPPER(")
                || upper.contains("TRIM(")) {
            return String.class;
        }
        return java.math.BigDecimal.class;
    }

    public static CanonicalRewriteResult rewrite(String sql) {
        if (sql == null || sql.isBlank()) {
            return new CanonicalRewriteResult(sql == null ? "" : sql, List.of());
        }
        CanonicalSqlRewriter rewriter = new CanonicalSqlRewriter();
        String rewritten = rewriter.rewriteLevel(sql);
        return new CanonicalRewriteResult(rewritten, rewriter.markers);
    }

    private String rewriteLevel(String sql) {
        String core = sql.stripTrailing();
        String suffix = sql.substring(core.length());
        if (core.endsWith(";")) {
            core = core.substring(0, core.length() - 1);
        }
        String result = rewriteNestedSelects(core);
        result = rewriteExists(result);
        result = rewriteCase(result);
        result = rewriteExtract(result);
        result = rewriteFunctionCalls(result);
        result = rewriteDates(result);
        result = rewriteBetween(result);
        result = rewriteAggregateArgs(result);
        result = rewriteSelectItems(result);
        result = rewriteGroupBy(result);
        result = rewriteCommaFrom(result);
        result = rewriteConstantArithmetic(result);
        result = result.replaceAll("(?<=[0-9])AND(?=\\s|$)", " AND");

        return result + suffix;
    }

    private String rewriteNestedSelects(String sql) {
        StringBuilder out = new StringBuilder();
        int i = 0;
        while (i < sql.length()) {
            char c = sql.charAt(i);
            if (c == '\'') {
                int end = skipLiteral(sql, i);
                out.append(sql, i, end);
                i = end;
                continue;
            }
            if (c != '(') {
                out.append(c);
                i++;
                continue;
            }
            int close = matchingParen(sql, i);
            if (close < 0) {
                out.append(c);
                i++;
                continue;
            }
            String inner = sql.substring(i + 1, close);
            String trimmed = inner.trim();
            if (upper(trimmed).startsWith(SqlKeywords.SELECT) || upper(trimmed).startsWith("WITH")) {
                out.append('(').append(rewriteLevel(inner)).append(')');
                i = close + 1;
            } else {
                out.append(sql, i, close + 1);
                i = close + 1;
            }
        }
        return out.toString();
    }

    private String rewriteExists(String sql) {
        StringBuilder out = new StringBuilder();
        int pos = 0;
        while (true) {
            Matcher matcher = EXISTS_START.matcher(sql).region(pos, sql.length());
            if (!matcher.find()) {
                out.append(sql, pos, sql.length());
                return out.toString();
            }
            int start = matcher.start();
            int open = sql.indexOf('(', matcher.end() - 1);
            if (open < 0) {
                out.append(sql, pos, sql.length());
                return out.toString();
            }
            int close = matchingParen(sql, open);
            if (close < 0) {
                out.append(sql, pos, sql.length());
                return out.toString();
            }
            String subquery = sql.substring(open + 1, close);
            boolean negated = upper(matcher.group()).startsWith("NOT");
            String key = marker("EXISTS (" + subquery + ")", false);
            out.append(sql, pos, start);
            out.append(key).append(negated ? " = 0" : " = 1");
            pos = close + 1;
        }
    }

    private String rewriteCase(String sql) {
        StringBuilder out = new StringBuilder();
        int pos = 0;
        while (true) {
            int start = findOutsideLiterals(sql, CASE_START, pos);
            if (start < 0) {
                out.append(sql, pos, sql.length());
                return out.toString();
            }
            int end = findEndKeyword(sql, start, "END");
            if (end < 0) {
                out.append(sql, pos, sql.length());
                return out.toString();
            }
            int close = end + 3;
            String expression = sql.substring(start, close);
            out.append(sql, pos, start);
            out.append(marker(expression, false));
            pos = close;
        }
    }

    private String rewriteExtract(String sql) {
        StringBuilder out = new StringBuilder();
        int pos = 0;
        while (true) {
            Matcher matcher = EXTRACT.matcher(sql).region(pos, sql.length());
            if (!matcher.find()) {
                out.append(sql, pos, sql.length());
                return out.toString();
            }
            int start = matcher.start();
            int valueStart = matcher.end();
            int close = findClosingKeyword(sql, valueStart, ")");
            if (close < 0) {
                out.append(sql, pos, sql.length());
                return out.toString();
            }
            String field = matcher.group(1).toUpperCase(Locale.ROOT);
            String value = sql.substring(valueStart, close).trim();
            out.append(sql, pos, start);
            out.append(marker(field + "(" + value + ")", false));
            pos = close + 1;
        }
    }

    private String rewriteFunctionCalls(String sql) {
        Pattern functions = Pattern.compile("(?i)\\b(SUBSTR|SUBSTRING|ROUND|LOWER|UPPER|TRIM|NEXTVAL|CURRVAL)\\s*\\(");
        StringBuilder out = new StringBuilder();
        int pos = 0;
        while (true) {
            Matcher matcher = functions.matcher(sql).region(pos, sql.length());
            if (!matcher.find()) {
                out.append(sql, pos, sql.length());
                return out.toString();
            }
            int open = matcher.end() - 1;
            int close = matchingParen(sql, open);
            if (close < 0) {
                out.append(sql, pos, sql.length());
                return out.toString();
            }
            String call = sql.substring(matcher.start(), close + 1);
            out.append(sql, pos, matcher.start());
            out.append(marker(call, false));
            pos = close + 1;
        }
    }

    private String rewriteDates(String sql) {
        String result = DATE_LITERAL.matcher(sql).replaceAll(match -> "'" + match.group(1) + "'");
        Matcher interval = INTERVAL_TAIL.matcher(result);
        StringBuilder out = new StringBuilder();
        int pos = 0;
        while (interval.find(pos)) {
            int start = interval.start();
            int argStart = findExpressionStart(result, start);
            String left = result.substring(argStart, start).trim();
            String sign = interval.group(1);
            String folded;
            try {
                folded = SqlExpressionParser.foldConstant(left + " " + sign + " INTERVAL '" + interval.group(2)
                        + "' " + interval.group(3));
            } catch (RuntimeException e) {
                folded = left + " " + sign + " INTERVAL '" + interval.group(2) + "' " + interval.group(3);
            }
            out.append(result, pos, argStart);
            out.append(folded);
            pos = interval.end();
            interval = INTERVAL_TAIL.matcher(result);
        }
        out.append(result, pos, result.length());
        return out.toString();
    }

    private String rewriteBetween(String sql) {
        Pattern between = Pattern.compile("(?i)\\bBETWEEN\\b");
        Pattern lhsPattern = Pattern.compile("([A-Za-z_][A-Za-z0-9_$]*(?:\\.[A-Za-z_][A-Za-z0-9_$]*)?)\\s*$");
        StringBuilder out = new StringBuilder();
        int pos = 0;
        while (true) {
            Matcher matcher = between.matcher(sql).region(pos, sql.length());
            if (!matcher.find()) {
                out.append(sql, pos, sql.length());
                return out.toString();
            }
            int start = matcher.start();
            Matcher lhs = lhsPattern.matcher(sql.substring(0, start));
            if (!lhs.find()) {
                out.append(sql, pos, sql.length());
                return out.toString();
            }
            int lhsStart = lhs.start();
            String column = lhs.group(1);
            int and = findTopLevelKeyword(sql, matcher.end(), "AND");
            if (and < 0) {
                out.append(sql, pos, sql.length());
                return out.toString();
            }
            String low = foldIfConstant(sql.substring(matcher.end(), and).trim());
            int highStart = and + 3;
            int highStop = findTopLevelKeyword(sql, highStart, "AND", "OR", SqlKeywords.GROUP_BY, SqlKeywords.ORDER_BY, SqlKeywords.HAVING, SqlKeywords.LIMIT);
            if (highStop < 0) {
                highStop = sql.length();
            }
            String high = foldIfConstant(sql.substring(highStart, highStop).trim());
            out.append(sql, pos, lhsStart);
            out.append(column).append(" >= ").append(low)
                    .append(" AND ").append(column).append(" <= ").append(high);
            pos = highStop;
        }
    }

    private String rewriteAggregateArgs(String sql) {
        StringBuilder out = new StringBuilder();
        int pos = 0;
        while (true) {
            Matcher matcher = AGGREGATE.matcher(sql).region(pos, sql.length());
            if (!matcher.find()) {
                out.append(sql, pos, sql.length());
                return out.toString();
            }
            int open = matcher.end() - 1;
            int close = matchingParen(sql, open);
            if (close < 0) {
                out.append(sql, pos, sql.length());
                return out.toString();
            }
            String arg = sql.substring(open + 1, close).trim();
            String replacement = isPlainAggregateArg(arg)
                    ? sql.substring(matcher.start(), close + 1)
                    : matcher.group(1) + "(" + marker(arg, false) + ")";
            out.append(sql, pos, matcher.start());
            out.append(replacement);
            pos = close + 1;
        }
    }

    private static boolean isPlainAggregateArg(String arg) {
        return arg.isEmpty() || arg.equals("*") || isMarker(arg) || isSimpleColumn(arg)
                || upper(arg).startsWith(SqlKeywords.SELECT) || upper(arg).startsWith("DISTINCT ");
    }

    private String rewriteSelectItems(String sql) {
        int from = findTopLevelKeyword(sql, 0, "FROM");
        if (from < 0) {
            return sql;
        }
        int select = findTopLevelKeyword(sql, 0, SqlKeywords.SELECT);
        if (select < 0 || select > from) {
            return sql;
        }
        String before = sql.substring(0, select + 6);
        String list = sql.substring(select + 6, from);
        String after = sql.substring(from);
        List<String> items = splitTopLevel(list, ',');
        List<String> rewrittenItems = new ArrayList<>();
        for (String item : items) {
            rewrittenItems.add(rewriteProjectionItem(item));
        }
        StringBuilder rewritten = new StringBuilder();
        if (!hiddenAggregates.isEmpty()) {
            rewritten.append(String.join(",", hiddenAggregates));
        }
        for (String item : rewrittenItems) {
            if (rewritten.length() > 0) {
                rewritten.append(',');
            }
            rewritten.append(item);
        }
        return before + rewritten + after;
    }

    private String rewriteProjectionItem(String item) {
        String original = item.trim();
        if (original.isEmpty()) {
            return item;
        }
        int leading = item.length() - item.stripLeading().length();
        String prefix = item.substring(0, leading);
        String trailing = item.substring(item.stripTrailing().length());
        String body = original;
        String alias = null;
        Matcher as = Pattern.compile("(?is)^(.*?)\\s+AS\\s+([A-Z_][A-Z0-9_$]*)$").matcher(original);
        if (as.matches()) {
            body = as.group(1).trim();
            alias = as.group(2);
        }
        if (isMarker(body) || isSimpleColumn(body) || upper(body).equals("*") || !containsExpression(body)) {
            return item;
        }
        boolean afterAggregation = AGGREGATE.matcher(body).find() || hasAggregateKey(body);
        String expression = body;
        Matcher aggregateMatcher = Pattern.compile("(?i)\\b(SUM|AVG|COUNT|MIN|MAX)\\s*\\(([^()]*)\\)")
                .matcher(body);
        StringBuilder expanded = new StringBuilder();
        int pos = 0;
        while (aggregateMatcher.find(pos)) {
            String call = aggregateMatcher.group();
            if (matchingParen(call, call.indexOf('(')) != call.length() - 1) {
                continue;
            }
            String hidden = "__TPC_AGG_" + hiddenAggregates.size();
            hiddenAggregates.add(call + " AS " + hidden);
            expanded.append(body, pos, aggregateMatcher.start()).append(hidden);
            pos = aggregateMatcher.end();
        }
        if (pos > 0) {
            expanded.append(body.substring(pos));
            expression = expanded.toString();
        }
        String key = marker(expression, afterAggregation);
        return prefix + (alias == null ? key : key + " AS " + alias) + trailing;
    }

    private String rewriteGroupBy(String sql) {
        int group = findTopLevelKeyword(sql, 0, SqlKeywords.GROUP_BY);
        if (group < 0) {
            return sql;
        }
        int start = group + 8;
        int end = findTopLevelKeyword(sql, start, SqlKeywords.HAVING, SqlKeywords.ORDER_BY, SqlKeywords.LIMIT, "OFFSET", SqlKeywords.UNION);
        if (end < 0) {
            end = sql.length();
        }
        String list = sql.substring(start, end);
        List<String> items = splitTopLevel(list, ',');
        StringBuilder rewritten = new StringBuilder();
        for (String item : items) {
            if (rewritten.length() > 0) {
                rewritten.append(',');
            }
            String body = item.trim();
            if (isMarker(body) || isSimpleColumn(body)) {
                rewritten.append(item);
            } else if (containsExpression(body)) {
                rewritten.append(marker(body, false));
            } else {
                rewritten.append(item);
            }
        }
        return sql.substring(0, start) + rewritten + sql.substring(end);
    }

    private String rewriteCommaFrom(String sql) {
        int from = findTopLevelKeyword(sql, 0, "FROM");
        if (from < 0) {
            return sql;
        }
        int start = from + 4;
        int end = findTopLevelKeyword(sql, start, "WHERE", SqlKeywords.GROUP_BY, SqlKeywords.HAVING, SqlKeywords.ORDER_BY, SqlKeywords.LIMIT, "OFFSET", SqlKeywords.UNION);
        if (end < 0) {
            end = sql.length();
        }
        String clause = sql.substring(start, end);
        StringBuilder rewritten = new StringBuilder();
        int depth = 0;
        boolean quoted = false;
        for (int i = 0; i < clause.length(); i++) {
            char c = clause.charAt(i);
            if (c == '\'') {
                quoted = !quoted;
            }
            if (quoted) {
                rewritten.append(c);
                continue;
            }
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            }
            if (c == ',' && depth == 0) {
                rewritten.append(" CROSS JOIN ");
            } else {
                rewritten.append(c);
            }
        }
        return sql.substring(0, start) + rewritten + sql.substring(end);
    }
    private static String qualify(String column, List<String> tables, List<String> joined) {
        int dot = column.indexOf('.');
        String bare = dot < 0 ? column : column.substring(dot + 1);
        String table = dot < 0 ? tableOf(column, tables) : column.substring(0, dot);
        for (String item : joined) {
            String[] tokens = item.trim().split("\\s+");
            if (tokens[0].equalsIgnoreCase(table)) {
                String qualifier = tokens.length > 1 && !tokens[1].equalsIgnoreCase("ON") ? tokens[1] : tokens[0];
                return qualifier + "." + bare;
            }
        }
        return table.isEmpty() ? bare : table + "." + bare;
    }

    private static List<String> splitConditions(String whereClause) {
        List<String> parts = new ArrayList<>();
        int depth = 0;
        boolean quoted = false;
        int start = 0;
        Pattern and = Pattern.compile("(?i)\\bAND\\b");
        int i = 0;
        while (i < whereClause.length()) {
            char c = whereClause.charAt(i);
            if (c == '\'') {
                quoted = !quoted;
            }
            if (quoted) {
                i++;
                continue;
            }
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (depth == 0 && i > start) {
                Matcher matcher = and.matcher(whereClause).region(i, whereClause.length());
                if (matcher.lookingAt()) {
                    parts.add(whereClause.substring(start, i));
                    i = matcher.end() - 1;
                    start = i + 1;
                }
            }
            i++;
        }
        parts.add(whereClause.substring(start));
        return parts;
    }

    private static String tableOf(String column, List<String> tables) {
        int dot = column.indexOf('.');
        if (dot >= 0) {
            return tableOfQualified(column.substring(0, dot), tables);
        }
        return tableOfPrefix(column.toUpperCase(Locale.ROOT));
    }

    private static String tableOfQualified(String qualifier, List<String> tables) {
        for (String table : tables) {
            String normalized = table.trim();
            String[] tokens = normalized.split("\\s+");
            if (qualifier.equalsIgnoreCase(tokens[0])
                    || (tokens.length > 1 && qualifier.equalsIgnoreCase(tokens[1]))) {
                return tokens[0];
            }
        }
        return "";
    }

    private static String tableOfPrefix(String upper) {
        for (Map.Entry<String, String> entry : TABLE_PREFIXES.entrySet()) {
            if (upper.startsWith(entry.getKey())) {
                return entry.getValue();
            }
        }
        return "";
    }

    private String rewriteConstantArithmetic(String sql) {
        Matcher matcher = NUMBER_ARITHMETIC.matcher(sql);
        return matcher.replaceAll(match -> match.group(1) + " " + foldIfConstant(match.group(2)));
    }

    private String foldIfConstant(String expression) {
        if (!SqlExpressionParser.containsColumnReference(expression)) {
            try {
                return SqlExpressionParser.foldConstant(expression);
            } catch (RuntimeException ignored) {
                return expression;
            }
        }
        return expression;
    }

    private boolean containsExpression(String body) {
        Matcher plainAggregate = Pattern.compile(
                "(?i)^(SUM|AVG|COUNT|MIN|MAX)\\s*\\(\\s*(\\*|[A-Z_][A-Z0-9_.]*)\\s*\\)$")
                .matcher(body);
        if (plainAggregate.matches()) {
            return false;
        }
        if (AGGREGATE.matcher(body).find() && !hasArithmetic(body)) {
            return false;
        }
        return hasArithmetic(body) || body.contains("(") || hasAggregateKey(body);
    }

    private static boolean hasArithmetic(String text) {
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if ((c == '*' || c == '/' || c == '+' || c == '-') && i > 0 && i + 1 < text.length()) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasAggregateKey(String text) {
        Matcher matcher = Pattern.compile("\\b_(?:SQL|TPC)_[0-9]+\\b").matcher(text);
        return matcher.find();
    }

    private static boolean isMarker(String text) {
        return text.matches("(?i)__[A-Z0-9_]+");
    }

    private static boolean isSimpleColumn(String text) {
        return IDENT.matcher(text).matches() || text.matches("(?i)[A-Z_][A-Z0-9_$]*\\.[A-Z_][A-Z0-9_$]*");
    }

    private String marker(String expression, boolean afterAggregation) {
        String cacheKey = expression + "|" + afterAggregation;
        String existing = markerCache.get(cacheKey);
        if (existing != null) {
            return existing;
        }
        String key = "__SQL_TPC_" + counter++;
        MARKER_TYPES.put(key, markerType(expression));
        markerCache.put(cacheKey, key);
        markers.add(new SqlMarker(key, expression, afterAggregation));
        SqlMarkerContext.add(new SqlMarker(key, expression, afterAggregation));
        return key;
    }

    private static String upper(String text) {
        return text.toUpperCase(Locale.ROOT);
    }

    private static List<String> splitTopLevel(String text, char delimiter) {
        List<String> parts = new ArrayList<>();
        int depth = 0;
        boolean quoted = false;
        int start = 0;
        for (int i = 0; i < text.length(); i++) {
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
                depth--;
            } else if (c == delimiter && depth == 0) {
                parts.add(text.substring(start, i));
                start = i + 1;
            }
        }
        parts.add(text.substring(start));
        return parts;
    }

    private static int findTopLevelKeyword(String sql, int from, String... keywords) {
        int depth = 0;
        boolean quoted = false;
        for (int i = from; i < sql.length(); i++) {
            char c = sql.charAt(i);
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
                depth--;
                continue;
            }
            if (depth != 0) {
                continue;
            }
            for (String keyword : keywords) {
                Pattern pattern = Pattern.compile("(?i)\\b" + keyword.replace(" ", "\\s+") + "\\b");
                Matcher matcher = pattern.matcher(sql).region(i, sql.length());
                if (matcher.lookingAt()) {
                    return i;
                }
            }
        }
        return -1;
    }

    private static int findOutsideLiterals(String sql, Pattern pattern, int from) {
        boolean quoted = false;
        for (int i = from; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (c == '\'') {
                quoted = !quoted;
            }
            if (quoted) {
                continue;
            }
            Matcher matcher = pattern.matcher(sql).region(i, sql.length());
            if (matcher.lookingAt()) {
                return i;
            }
        }
        return -1;
    }

    private static int findEndKeyword(String sql, int from, String keyword) {
        int depth = 0;
        boolean quoted = false;
        Pattern pattern = Pattern.compile("(?i)\\b" + keyword + "\\b");
        for (int i = from; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (c == '\'') {
                quoted = !quoted;
            }
            if (quoted) {
                continue;
            }
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            }
            Matcher matcher = pattern.matcher(sql).region(i, sql.length());
            if (matcher.lookingAt()) {
                return i;
            }
        }
        return -1;
    }

    private static int findClosingKeyword(String sql, int from, String token) {
        int depth = 0;
        boolean quoted = false;
        for (int i = from; i < sql.length(); i++) {
            char c = sql.charAt(i);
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
        }
        return -1;
    }

    private static int findExpressionStart(String sql, int keywordStart) {
        int i = keywordStart - 1;
        while (i >= 0 && Character.isWhitespace(sql.charAt(i))) {
            i--;
        }
        int end = i + 1;
        i = backtrackExpressionStart(sql, i);
        int start = i + 1;
        while (start < end && Character.isWhitespace(sql.charAt(start))) {
            start++;
        }
        return start;
    }

    private static int backtrackExpressionStart(String sql, int from) {
        int depth = 0;
        int i = from;
        while (i >= 0) {
            char c = sql.charAt(i);
            if (c == '\'') {
                int open = findOpeningQuote(sql, i);
                if (open < 0) {
                    return -1;
                }
                i = open - 1;
                continue;
            }
            if (c == ')') {
                depth++;
                i--;
                continue;
            }
            if (c == '(') {
                if (depth == 0) {
                    return i;
                }
                depth--;
                i--;
                continue;
            }
            int stop = boundaryStop(sql, i, c, depth);
            if (stop >= 0) {
                return stop;
            }
            i--;
        }
        return -1;
    }

    private static int findOpeningQuote(String sql, int from) {
        for (int i = from - 1; i >= 0; i--) {
            if (sql.charAt(i) == '\'') {
                return i;
            }
        }
        return -1;
    }

    private static int boundaryStop(String sql, int i, char c, int depth) {
        if (depth != 0) {
            return -1;
        }
        if (c == ',' || c == '=' || c == '<' || c == '>' || c == '!') {
            return i;
        }
        if (!Character.isWhitespace(c)) {
            return -1;
        }
        String word = sql.substring(Math.max(0, i - 4), i).trim();
        return upper(word).equals("AND") || upper(word).equals("OR") ? i + 1 : -1;
    }

    private static int findClauseEnd(String sql, int from) {
        int end = findTopLevelKeyword(sql, from, "AND", "OR", SqlKeywords.GROUP_BY, SqlKeywords.ORDER_BY, SqlKeywords.HAVING, SqlKeywords.LIMIT, SqlKeywords.UNION);
        return end < 0 ? sql.length() : end;
    }

    private static int matchingParen(String sql, int open) {
        int depth = 0;
        boolean quoted = false;
        for (int i = open; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (c == '\'') {
                quoted = !quoted;
            }
            if (quoted) {
                continue;
            }
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                if (--depth == 0) {
                    return i;
                }
            }
        }
        return -1;
    }

    private static int skipLiteral(String sql, int start) {
        boolean quoted = false;
        int i = start;
        while (i < sql.length()) {
            if (sql.charAt(i) == '\'') {
                if (quoted && i + 1 < sql.length() && sql.charAt(i + 1) == '\'') {
                    i += 2;
                    continue;
                }
                quoted = !quoted;
                if (!quoted) {
                    return i + 1;
                }
            }
            i++;
        }
        return sql.length();
    }
}
