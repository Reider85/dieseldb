package diesel.view;

import diesel.SqlKeywords;

import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class ViewExpander {

    public record Rewrite(String sql, String viewName) {}

    private static final Pattern EXPLAIN_PREFIX = Pattern.compile(
            "(?is)^(\\s*EXPLAIN\\s+(?:(?:ANALYZE|VERBOSE)\\s+){0,2})(SELECT\\b.*)$");
    private static final Set<String> TAIL_KEYWORDS = Set.of(
            "WHERE", "ORDER", "GROUP", "HAVING", "LIMIT", "OFFSET", "JOIN", "INNER", "LEFT",
            "RIGHT", "FULL", "CROSS", "OUTER", "NATURAL", "ON", "UNION", "INTERSECT", "EXCEPT",
            "AND", "OR", "INTO", "WINDOW", "FOR", "QUALIFY");

    private final ViewRegistry registry;

    public ViewExpander(ViewRegistry registry) {
        this.registry = registry;
    }

    public Rewrite expand(String sql) {
        if (sql == null || (registry.isEmpty() && !registry.hasDroppedViews())) {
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
        int from = findTopLevel(candidate, SqlKeywords.FROM);
        if (from < 0) {
            return null;
        }
        TableName source = readTable(candidate, from + SqlKeywords.FROM.length());
        if (source == null) {
            return null;
        }
        if (!registry.isView(source.name())) {
            if (registry.isDropped(source.name())) {
                throw new ViewNotFoundException("View " + source.name() + " does not exist");
            }
            return null;
        }
        ViewDefinition definition = registry.getView(source.name());
        Alias alias = readAlias(candidate, source.end());
        String aliasToken = alias == null ? candidate.substring(source.start(), source.end()) : alias.token();
        int tailStart = alias == null ? source.end() : alias.end();
        String rewritten = prefix + candidate.substring(0, from + SqlKeywords.FROM.length())
                + " (" + stripTerminator(definition.getSelectSql()) + ") AS " + aliasToken
                + candidate.substring(tailStart);
        return new Rewrite(rewritten, definition.getViewName());
    }

    private static boolean startsWithSelect(String sql) {
        return sql.length() > SqlKeywords.SELECT.length()
                && sql.regionMatches(true, 0, SqlKeywords.SELECT, 0, SqlKeywords.SELECT.length())
                && !Character.isLetterOrDigit(sql.charAt(SqlKeywords.SELECT.length()));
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
        int i = 0;
        while (i < sql.length()) {
            char c = sql.charAt(i);
            if (isQuoteChar(c)) {
                int end = endOfQuoted(sql, i + 1, c);
                if (end < 0) {
                    break;
                }
                i = end;
            } else if (c == '(' || c == ')') {
                depth += c == '(' ? 1 : -1;
            } else if (depth == 0 && isKeywordAt(sql, i, keyword)) {
                return i;
            }
            i++;
        }
        return -1;
    }

    private static boolean isQuoteChar(char c) {
        return c == '\'' || c == '"';
    }

    /** Returns the index of the closing quote, or {@code -1} when unterminated. */
    private static int endOfQuoted(String sql, int start, char quote) {
        int i = start;
        while (i < sql.length()) {
            if (sql.charAt(i) == quote) {
                if (quote == '\'' && i + 1 < sql.length() && sql.charAt(i + 1) == '\'') {
                    i++;
                } else {
                    return i;
                }
            }
            i++;
        }
        return -1;
    }

    private static boolean isKeywordAt(String sql, int index, String keyword) {
        if (index > 0 && (Character.isLetterOrDigit(sql.charAt(index - 1)) || sql.charAt(index - 1) == '_')) {
            return false;
        }
        int end = index + keyword.length();
        if (end > sql.length() || !sql.regionMatches(true, index, keyword, 0, keyword.length())) {
            return false;
        }
        return end == sql.length()
                || !(Character.isLetterOrDigit(sql.charAt(end)) || sql.charAt(end) == '_');
    }

    private record TableName(String name, int start, int end) {}

    private static TableName readTable(String sql, int fromIndex) {
        int i = skipWhitespace(sql, fromIndex);
        if (i >= sql.length()) {
            return null;
        }
        int start = i;
        int end = readIdentifierEnd(sql, i);
        if (end <= start) {
            return null;
        }
        String token = sql.substring(start, end);
        String name = token.startsWith("\"") ? token.substring(1, token.length() - 1) : token;
        return new TableName(name, start, end);
    }

    private record Alias(String token, int end) {}

    private static Alias readAlias(String sql, int fromIndex) {
        int i = skipWhitespace(sql, fromIndex);
        if (i >= sql.length()) {
            return null;
        }
        if (isKeywordAt(sql, i, SqlKeywords.AS)) {
            i = skipWhitespace(sql, i + SqlKeywords.AS.length());
            int end = readIdentifierEnd(sql, i);
            return end > i ? new Alias(sql.substring(i, end), end) : null;
        }
        int end = readIdentifierEnd(sql, i);
        if (end <= i) {
            return null;
        }
        String token = sql.substring(i, end);
        if (TAIL_KEYWORDS.contains(token.toUpperCase(java.util.Locale.ROOT))) {
            return null;
        }
        return new Alias(token, end);
    }

    private static int readIdentifierEnd(String sql, int start) {
        if (start >= sql.length()) {
            return start;
        }
        if (sql.charAt(start) == '"') {
            return endOfQuotedIdentifier(sql, start);
        }
        int i = start;
        while (i < sql.length() && (Character.isLetterOrDigit(sql.charAt(i))
                || sql.charAt(i) == '_' || sql.charAt(i) == '$')) {
            i++;
        }
        return i;
    }

    private static int endOfQuotedIdentifier(String sql, int start) {
        int i = start + 1;
        while (i < sql.length()) {
            if (sql.charAt(i) == '"') {
                if (i + 1 < sql.length() && sql.charAt(i + 1) == '"') {
                    i += 2;
                } else {
                    return i + 1;
                }
            } else {
                i++;
            }
        }
        return start;
    }

    private static int skipWhitespace(String sql, int pos) {
        while (pos < sql.length() && Character.isWhitespace(sql.charAt(pos))) {
            pos++;
        }
        return pos;
    }
}
