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


    private static final String FROM_INFIX = " FROM ";
    private static final String SELECT_PREFIX = "SELECT ";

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

    private record ParsedQuery(String prefix, String candidate, int from, TableName source, String tail) {}

    public Rewrite rewrite(String sql) {
        if (sql == null || manager.getAllViews().isEmpty()) {
            return null;
        }
        ParsedQuery query = parseQuery(sql);
        if (query == null) {
            return null;
        }
        String key = normalized(query.candidate());
        for (MaterializedViewDefinition definition : manager.getAllViews()) {
            Rewrite result = tryRewrite(query, key, definition);
            if (result != null) {
                return result;
            }
        }
        return null;
    }

    private ParsedQuery parseQuery(String sql) {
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
        int from = findTopLevel(candidate, "FROM");
        if (from < 0) {
            return null;
        }
        TableName source = readTable(candidate, from + 4);
        if (source == null) {
            return null;
        }
        return new ParsedQuery(prefix, candidate, from, source, candidate.substring(source.end()));
    }

    private Rewrite tryRewrite(ParsedQuery query, String key, MaterializedViewDefinition definition) {
        if (!usable.test(definition)) {
            return null;
        }
        List<String> viewColumns = columns.apply(definition.getViewName());
        if (viewColumns == null || viewColumns.isEmpty()) {
            return null;
        }
        if (key.equals(normalized(definition.getSelectSql()))) {
            Rewrite exact = exactRewrite(query.prefix(), query.candidate(), query.from(),
                    query.source(), query.tail(), definition, viewColumns);
            if (exact != null) {
                return exact;
            }
        }
        return subsetRewrite(query.prefix(), query.candidate(), query.from(), query.source(),
                query.tail(), query.source().name(), definition, viewColumns);
    }

    private Rewrite exactRewrite(String prefix, String sql, int from, TableName source, String tail,
                                 MaterializedViewDefinition definition, List<String> viewColumns) {
        if (AGGREGATE.matcher(definition.getSelectSql()).find()) {
            String projection = viewColumns.stream().map(QueryRewriter::quote).reduce((a, b) -> a + ", " + b).orElse("");
            return new Rewrite(prefix + SELECT_PREFIX + projection + FROM_INFIX + definition.getViewName(),
                    definition.getViewName());
        }
        String projection = sql.substring(6, from).trim();
        if (projection.isEmpty() || projection.contains(".")) {
            return null;
        }
        if (tail.matches("(?is).*\\b" + java.util.regex.Pattern.quote(source.name) + "\\s*\\..*")) {
            return null;
        }
        String rewritten = prefix + SELECT_PREFIX + projection + FROM_INFIX + definition.getViewName() + tail;
        return new Rewrite(rewritten, definition.getViewName());
    }

    private Rewrite subsetRewrite(String prefix, String sql, int from, TableName source, String tail,
                                  String sourceName, MaterializedViewDefinition definition,
                                  List<String> viewColumns) {
        if (!canSubsetRewrite(sourceName, definition, sql)) {
            return null;
        }
        String projection = sql.substring(6, from).trim();
        if (projection.isEmpty() || projection.equals("*")) {
            return null;
        }
        List<String> projected = projectColumns(projection, viewColumns);
        if (projected == null || !tailUsesOnlyViewColumns(tail, viewColumns)) {
            return null;
        }
        String rewritten = prefix + SELECT_PREFIX + String.join(", ", projected)
                + FROM_INFIX + definition.getViewName() + tail;
        return new Rewrite(rewritten, definition.getViewName());
    }

    private boolean canSubsetRewrite(String sourceName, MaterializedViewDefinition definition, String sql) {
        return definition.getSourceTables().size() == 1
                && definition.readsTable(sourceName)
                && !AGGREGATE.matcher(definition.getSelectSql()).find()
                && !BLOCKED.matcher(definition.getSelectSql()).find()
                && !MV_TAIL.matcher(definition.getSelectSql()).find()
                && !AGGREGATE.matcher(sql).find()
                && !BLOCKED.matcher(sql).find();
    }

    private List<String> projectColumns(String projection, List<String> viewColumns) {
        List<String> projected = new ArrayList<>();
        for (String item : splitTopLevel(projection)) {
            String rewritten = projectColumn(item.trim(), viewColumns);
            if (rewritten == null) {
                return null;
            }
            projected.add(rewritten);
        }
        return projected;
    }

    private String projectColumn(String column, List<String> viewColumns) {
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
        return quote(viewColumn) + (alias == null ? "" : " AS " + quote(alias));
    }

    private boolean tailUsesOnlyViewColumns(String tail, List<String> viewColumns) {
        for (SqlLexer.Token token : new SqlLexer().tokenize(tail)) {
            if (token.type == SqlLexer.TokenType.IDENTIFIER
                    && findColumn(viewColumns, token.value) == null) {
                return false;
            }
            if (token.type == SqlLexer.TokenType.KEYWORD
                    && "SELECT".equalsIgnoreCase(token.value)) {
                return false;
            }
        }
        return true;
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

    private record QuoteState(char quote, int lastIndex) {}

    private static int findTopLevel(String sql, String keyword) {
        int depth = 0;
        char quote = 0;
        int i = 0;
        while (i < sql.length()) {
            char c = sql.charAt(i);
            if (quote != 0) {
                QuoteState state = advanceQuote(sql, i, quote);
                quote = state.quote();
                i = state.lastIndex();
            } else if (c == '\'' || c == '"') {
                quote = c;
            } else {
                depth = updateDepth(sql, i, c, depth, keyword);
                if (depth == Integer.MIN_VALUE) {
                    return i;
                }
            }
            i++;
        }
        return -1;
    }

    private static QuoteState advanceQuote(String sql, int index, char quote) {
        char c = sql.charAt(index);
        if (c != quote) {
            return new QuoteState(quote, index);
        }
        if (quote == '\'' && index + 1 < sql.length() && sql.charAt(index + 1) == '\'') {
            return new QuoteState(quote, index + 1);
        }
        return new QuoteState('\0', index);
    }

    /** Returns a sentinel when a top-level keyword is found, otherwise the updated parenthesis depth. */
    private static int updateDepth(String sql, int index, char c, int depth, String keyword) {
        if (c == '(') {
            return depth + 1;
        }
        if (c == ')') {
            return depth - 1;
        }
        if (depth == 0 && isKeywordAt(sql, index, keyword)) {
            return Integer.MIN_VALUE;
        }
        return depth;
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
        int start = skipWhitespace(sql, fromIndex);
        if (start >= sql.length()) {
            return null;
        }
        if (sql.charAt(start) == '"') {
            return readQuotedTableName(sql, start);
        }
        int i = start;
        while (i < sql.length() && (Character.isLetterOrDigit(sql.charAt(i))
                || sql.charAt(i) == '_' || sql.charAt(i) == '$')) {
            i++;
        }
        if (i == start) {
            return null;
        }
        return new TableName(unquote(sql.substring(start, i)), i);
    }

    private static int skipWhitespace(String sql, int fromIndex) {
        int i = fromIndex;
        while (i < sql.length() && Character.isWhitespace(sql.charAt(i))) {
            i++;
        }
        return i;
    }

    private static TableName readQuotedTableName(String sql, int start) {
        int i = start + 1;
        while (i < sql.length() && sql.charAt(i) != '"') {
            i++;
        }
        if (i >= sql.length()) {
            return null;
        }
        return new TableName(sql.substring(start + 1, i), i + 1);
    }

    private record SplitState(int depth, int start, char quote) {}

    private static List<String> splitTopLevel(String text) {
        List<String> parts = new ArrayList<>();
        SplitState state = new SplitState(0, 0, '\0');
        for (int i = 0; i < text.length(); i++) {
            state = advanceSplit(text, i, state, parts);
        }
        parts.add(text.substring(state.start()));
        return parts;
    }

    private static SplitState advanceSplit(String text, int index, SplitState state, List<String> parts) {
        char c = text.charAt(index);
        if (state.quote() != 0) {
            return c == state.quote() ? new SplitState(state.depth(), state.start(), '\0') : state;
        }
        if (c == '\'' || c == '"') {
            return new SplitState(state.depth(), state.start(), c);
        }
        if (c == '(') {
            return new SplitState(state.depth() + 1, state.start(), '\0');
        }
        if (c == ')') {
            return new SplitState(state.depth() - 1, state.start(), '\0');
        }
        if (c == ',' && state.depth() == 0) {
            parts.add(text.substring(state.start(), index));
            return new SplitState(state.depth(), index + 1, '\0');
        }
        return state;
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
