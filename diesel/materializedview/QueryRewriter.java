package diesel.materializedview;

import diesel.SqlLexer;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class QueryRewriter {

    public record Rewrite(String sql, String viewName) {}

    private static final Pattern EXPLAIN_PREFIX = Pattern.compile(
            "(?is)^(\\s*EXPLAIN\\s+(?:(?:ANALYZE|VERBOSE)\\s+){0,2})(SELECT\\b.*)$");
    private static final Pattern AGGREGATE = Pattern.compile("(?i)\\b(?:COUNT|SUM|AVG|MIN|MAX)\\s*\\(");
    private static final Pattern BLOCKED = Pattern.compile(
            "(?i)\\b(?:JOIN|DISTINCT|GROUP\\s+BY|HAVING|UNION|INTERSECT|EXCEPT|OVER|WITH)\\b");
    private static final Pattern MV_TAIL = Pattern.compile("(?i)\\b(?:WHERE|ORDER\\s+BY|LIMIT|OFFSET)\\b");
    private static final Pattern SIMPLE_IDENTIFIER = Pattern.compile("(?i)^(?:\\\"[^\\\"]+\\\"|[a-z_]\\w*)$");
    private static final Pattern TRAILING_ALIAS = Pattern.compile(
            "(?is)^(.*?)\\s+(?:AS\\s+)?(\\\"[^\\\"]+\\\"|[a-z_]\\w*)$");

    private final MaterializedViewManager manager;
    private final Function<String, List<String>> columns;
    private final Predicate<MaterializedViewDefinition> usable;

    public QueryRewriter(MaterializedViewManager manager,
                         Function<String, List<String>> columns,
                         Predicate<MaterializedViewDefinition> usable) {
        this.manager = manager;
        this.columns = columns;
        this.usable = usable;
    }

    public Rewrite rewrite(String sql) {
        if (sql == null || manager.getAllViews().isEmpty()) {
            return null;
        }
        String prefix = "";
        String inner = sql.trim();
        Matcher explain = EXPLAIN_PREFIX.matcher(inner);
        if (explain.matches()) {
            prefix = explain.group(1);
            inner = explain.group(2).trim();
        }
        if (!startsWithSelect(inner)) {
            return null;
        }
        String candidate = stripTerminator(inner);
        String key = normalized(candidate);
        int from = findTopLevel(candidate, "FROM");
        if (from < 0) {
            return null;
        }
        TableName source = readTable(candidate, from + 4);
        if (source == null) {
            return null;
        }
        String tail = candidate.substring(source.end());
        for (MaterializedViewDefinition definition : manager.getAllViews()) {
            if (!usable.test(definition)) {
                continue;
            }
            List<String> viewColumns = columns.apply(definition.getViewName());
            if (viewColumns == null || viewColumns.isEmpty()) {
                continue;
            }
            boolean exact = key.equals(normalized(definition.getSelectSql()));
            if (exact) {
                Rewrite result = exactRewrite(prefix, candidate, from, source, tail,
                        definition, viewColumns);
                if (result != null) {
                    return result;
                }
            }
            Rewrite result = subsetRewrite(prefix, candidate, from, source, tail,
                    source.name, definition, viewColumns);
            if (result != null) {
                return result;
            }
        }
        return null;
    }

    private Rewrite exactRewrite(String prefix, String sql, int from, TableName source, String tail,
                                 MaterializedViewDefinition definition, List<String> viewColumns) {
        if (AGGREGATE.matcher(definition.getSelectSql()).find()) {
            String projection = viewColumns.stream().map(QueryRewriter::quote).reduce((a, b) -> a + ", " + b).orElse("");
            return new Rewrite(prefix + "SELECT " + projection + " FROM " + definition.getViewName(),
                    definition.getViewName());
        }
        String projection = sql.substring(6, from).trim();
        if (projection.isEmpty() || projection.contains(".")) {
            return null;
        }
        if (tail.matches("(?is).*\\b" + java.util.regex.Pattern.quote(source.name) + "\\s*\\..*")) {
            return null;
        }
        String rewritten = prefix + "SELECT " + projection + " FROM " + definition.getViewName() + tail;
        return new Rewrite(rewritten, definition.getViewName());
    }

    private Rewrite subsetRewrite(String prefix, String sql, int from, TableName source, String tail,
                                  String sourceName, MaterializedViewDefinition definition,
                                  List<String> viewColumns) {
        if (definition.getSourceTables().size() != 1
                || !definition.readsTable(sourceName)
                || AGGREGATE.matcher(definition.getSelectSql()).find()
                || BLOCKED.matcher(definition.getSelectSql()).find()
                || MV_TAIL.matcher(definition.getSelectSql()).find()
                || AGGREGATE.matcher(sql).find()
                || BLOCKED.matcher(sql).find()) {
            return null;
        }
        String projection = sql.substring(6, from).trim();
        if (projection.isEmpty() || projection.equals("*")) {
            return null;
        }
        List<String> projected = new ArrayList<>();
        for (String item : splitTopLevel(projection)) {
            String column = item.trim();
            String alias = null;
            Matcher aliasMatcher = TRAILING_ALIAS.matcher(column);
            if (aliasMatcher.matches() && SIMPLE_IDENTIFIER.matcher(aliasMatcher.group(1)).matches()) {
                column = aliasMatcher.group(1).trim();
                alias = unquote(aliasMatcher.group(2));
            }
            if (!SIMPLE_IDENTIFIER.matcher(column).matches()) {
                return null;
            }
            String viewColumn = findColumn(viewColumns, unquote(column));
            if (viewColumn == null) {
                return null;
            }
            projected.add(quote(viewColumn) + (alias == null ? "" : " AS " + quote(alias)));
        }
        for (SqlLexer.Token token : new SqlLexer().tokenize(tail)) {
            if (token.type == SqlLexer.TokenType.IDENTIFIER
                    && findColumn(viewColumns, token.value) == null) {
                return null;
            }
            if (token.type == SqlLexer.TokenType.KEYWORD
                    && "SELECT".equalsIgnoreCase(token.value)) {
                return null;
            }
        }
        String rewritten = prefix + "SELECT " + String.join(", ", projected)
                + " FROM " + definition.getViewName() + tail;
        return new Rewrite(rewritten, definition.getViewName());
    }

    private static String normalized(String sql) {
        StringBuilder key = new StringBuilder();
        for (SqlLexer.Token token : new SqlLexer().tokenize(sql)) {
            switch (token.type) {
                case KEYWORD -> key.append(token.value);
                case IDENTIFIER -> key.append(token.value.toUpperCase(Locale.ROOT));
                case QUOTED_IDENTIFIER -> key.append('"').append(token.value).append('"');
                case INTEGER, DECIMAL, STRING_LITERAL -> key.append('?');
                case LITERAL, COMPARISON_OPERATOR, PUNCTUATION -> key.append(token.value);
            }
            key.append(' ');
        }
        return key.toString().trim();
    }

    private static boolean startsWithSelect(String sql) {
        return sql.length() > 6 && sql.regionMatches(true, 0, "SELECT", 0, 6)
                && !Character.isLetterOrDigit(sql.charAt(6));
    }

    private static String stripTerminator(String sql) {
        String result = sql.trim();
        while (result.endsWith(";")) {
            result = result.substring(0, result.length() - 1).trim();
        }
        return result;
    }

    private static int findTopLevel(String sql, String keyword) {
        int depth = 0;
        char quote = 0;
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (quote != 0) {
                if (c == quote) {
                    if (quote == '\'' && i + 1 < sql.length() && sql.charAt(i + 1) == '\'') {
                        i++;
                    } else {
                        quote = 0;
                    }
                }
                continue;
            }
            if (c == '\'' || c == '"') {
                quote = c;
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (depth == 0 && isKeywordAt(sql, i, keyword)) {
                return i;
            }
        }
        return -1;
    }

    private static boolean isKeywordAt(String sql, int index, String keyword) {
        if (index > 0 && (Character.isLetterOrDigit(sql.charAt(index - 1)) || sql.charAt(index - 1) == '_')) {
            return false;
        }
        int end = index + keyword.length();
        if (end > sql.length()) {
            return false;
        }
        if (!sql.regionMatches(true, index, keyword, 0, keyword.length())) {
            return false;
        }
        return end == sql.length()
                || !(Character.isLetterOrDigit(sql.charAt(end)) || sql.charAt(end) == '_');
    }

    private record TableName(String name, int end) {}

    private static TableName readTable(String sql, int fromIndex) {
        int i = fromIndex;
        while (i < sql.length() && Character.isWhitespace(sql.charAt(i))) {
            i++;
        }
        if (i >= sql.length()) {
            return null;
        }
        int start = i;
        if (sql.charAt(i) == '"') {
            i++;
            while (i < sql.length() && sql.charAt(i) != '"') {
                i++;
            }
            if (i >= sql.length()) {
                return null;
            }
            String name = sql.substring(start + 1, i);
            return new TableName(name, i + 1);
        }
        while (i < sql.length() && (Character.isLetterOrDigit(sql.charAt(i))
                || sql.charAt(i) == '_' || sql.charAt(i) == '$')) {
            i++;
        }
        if (i == start) {
            return null;
        }
        return new TableName(unquote(sql.substring(start, i)), i);
    }

    private static List<String> splitTopLevel(String text) {
        List<String> parts = new ArrayList<>();
        int depth = 0;
        int start = 0;
        char quote = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (quote != 0) {
                if (c == quote) {
                    quote = 0;
                }
                continue;
            }
            if (c == '\'' || c == '"') {
                quote = c;
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (c == ',' && depth == 0) {
                parts.add(text.substring(start, i));
                start = i + 1;
            }
        }
        parts.add(text.substring(start));
        return parts;
    }

    private static String findColumn(List<String> columns, String name) {
        for (String column : columns) {
            if (column.equalsIgnoreCase(name)) {
                return column;
            }
        }
        return null;
    }

    private static String unquote(String value) {
        if (value.length() >= 2 && value.startsWith("\"") && value.endsWith("\"")) {
            return value.substring(1, value.length() - 1);
        }
        return value;
    }

    private static String quote(String value) {
        return "\"" + value.replace("\"", "\"\"") + "\"";
    }
}
