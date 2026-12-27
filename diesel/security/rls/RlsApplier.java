package diesel.security.rls;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Injects the USING condition of the enabled policies into the SQL text before
 * parsing, so every SELECT/UPDATE/DELETE sees only rows allowed for the acting
 * user (prompt4 #119). INSERT has no WHERE clause; its policies are returned
 * to {@link RlsRowValidator} for row-level checking instead.
 */
public final class RlsApplier {

    public record Rewrite(String sql, String tableName, RowLevelSecurityPolicy.Command command,
                           List<String> expressions, List<String> policyNames,
                           List<RowLevelSecurityPolicy.Kind> kinds) {
    }

    private static final Pattern EXPLAIN_PREFIX = Pattern.compile(
            "(?is)^(\\s*EXPLAIN\\s+(?:(?:ANALYZE|VERBOSE)\\s+){0,2})(SELECT\\b.*)$");
    private static final Pattern CURRENT_USER_TOKEN = Pattern.compile("(?i)\\bCURRENT_USER\\b");
    private static final Pattern CURRENT_TENANT_TOKEN = Pattern.compile(
            "(?i)\\bCURRENT_TENANT(?:\\s*\\(\\s*\\))?");
    private static final String[] TAIL_CLAUSES = {"UNION", "INTERSECT", "EXCEPT", "ORDER",
            "GROUP", "HAVING", "LIMIT", "OFFSET", "FETCH", "FOR"};

    private final PolicyRegistry registry;

    public RlsApplier(PolicyRegistry registry) {
        this.registry = registry;
    }

    public Rewrite rewrite(String sql, String currentUser) {
        return rewrite(sql, currentUser, null);
    }

    public Rewrite rewrite(String sql, String currentUser, String tenant) {
        if (registry.isEmpty() || sql == null || sql.isBlank()) {
            return null;
        }
        String candidate = stripTerminator(sql);
        String prefix = "";
        Matcher explain = EXPLAIN_PREFIX.matcher(candidate);
        if (explain.matches()) {
            prefix = explain.group(1);
            candidate = explain.group(2);
        }
        RowLevelSecurityPolicy.Command command = commandOf(candidate);
        if (command == null) {
            return null;
        }
        String table = targetTable(candidate, command);
        if (table == null || !registry.isEnabled(table)) {
            return null;
        }
        List<RowLevelSecurityPolicy> policies = registry.policiesFor(table, command);
        if (policies.isEmpty()) {
            return null;
        }
        List<String> expressions = new ArrayList<>();
        List<String> names = new ArrayList<>();
        List<RowLevelSecurityPolicy.Kind> kinds = new ArrayList<>();
        for (RowLevelSecurityPolicy policy : policies) {
            expressions.add(substituteContext(policy.getExpression(), currentUser, tenant));
            names.add(policy.getName());
            kinds.add(policy.getKind());
        }
        String rewritten = command == RowLevelSecurityPolicy.Command.INSERT
                ? candidate : injectWhere(candidate, combine(expressions, kinds));
        return new Rewrite(prefix + rewritten, table, command,
                List.copyOf(expressions), List.copyOf(names), List.copyOf(kinds));
    }

    /** Returns the main table found by the same scanner used for policy injection. */
    public String targetTable(String sql) {
        String candidate = stripTerminator(sql == null ? "" : sql);
        Matcher explain = EXPLAIN_PREFIX.matcher(candidate);
        if (explain.matches()) {
            candidate = explain.group(2);
        }
        RowLevelSecurityPolicy.Command command = commandOf(candidate);
        return command == null ? null : targetTable(candidate, command);
    }

    /** True when the statement targets a table with RLS enabled (including plain views). */
    public boolean touchesEnabledTable(String sql) {
        String table = targetTable(sql);
        return table != null && registry.isEnabled(table);
    }

    private static RowLevelSecurityPolicy.Command commandOf(String sql) {
        if (startsWithKeyword(sql, "SELECT")) {
            return RowLevelSecurityPolicy.Command.SELECT;
        }
        if (startsWithKeyword(sql, "INSERT")) {
            return RowLevelSecurityPolicy.Command.INSERT;
        }
        if (startsWithKeyword(sql, "UPDATE")) {
            return RowLevelSecurityPolicy.Command.UPDATE;
        }
        if (startsWithKeyword(sql, "DELETE")) {
            return RowLevelSecurityPolicy.Command.DELETE;
        }
        return null;
    }

    private static String targetTable(String sql, RowLevelSecurityPolicy.Command command) {
        String anchor = switch (command) {
            case SELECT, DELETE, ALL -> "FROM";
            case INSERT -> "INTO";
            case UPDATE -> "UPDATE";
        };
        int pos = command == RowLevelSecurityPolicy.Command.UPDATE
                ? 0 : findTopLevelKeyword(sql, anchor);
        if (pos < 0) {
            return null;
        }
        return readIdentifier(sql, pos + anchor.length());
    }

    /** OR the permissive policies together, AND the restrictive ones, then AND both groups. */
    private static String combine(List<String> expressions, List<RowLevelSecurityPolicy.Kind> kinds) {
        List<String> permissive = new ArrayList<>();
        List<String> restrictive = new ArrayList<>();
        for (int i = 0; i < expressions.size(); i++) {
            RowLevelSecurityPolicy.Kind kind = i < kinds.size()
                    ? kinds.get(i) : RowLevelSecurityPolicy.Kind.PERMISSIVE;
            if (kind == RowLevelSecurityPolicy.Kind.RESTRICTIVE) {
                restrictive.add(expressions.get(i));
            } else {
                permissive.add(expressions.get(i));
            }
        }
        String permissivePart = join(permissive, " OR ");
        String restrictivePart = join(restrictive, " AND ");
        if (permissivePart.isEmpty()) {
            return restrictivePart;
        }
        if (restrictivePart.isEmpty()) {
            return permissivePart;
        }
        return "(" + permissivePart + ") AND (" + restrictivePart + ")";
    }

    private static String join(List<String> expressions, String operator) {
        if (expressions.isEmpty()) {
            return "";
        }
        StringBuilder joined = new StringBuilder();
        for (String expression : expressions) {
            if (joined.length() > 0) {
                joined.append(operator);
            }
            joined.append('(').append(expression).append(')');
        }
        return joined.toString();
    }

    private static String injectWhere(String sql, String condition) {
        int where = findTopLevelKeyword(sql, "WHERE");
        if (where >= 0) {
            int insertAt = skipWhitespace(sql, where + "WHERE".length());
            return sql.substring(0, insertAt) + "(" + condition + ") AND " + sql.substring(insertAt);
        }
        int tail = sql.length();
        for (String clause : TAIL_CLAUSES) {
            int pos = findTopLevelKeyword(sql, clause);
            if (pos >= 0 && pos < tail) {
                tail = pos;
            }
        }
        return sql.substring(0, tail) + " WHERE " + condition + sql.substring(tail);
    }

    private static String substituteContext(String expression, String user, String tenant) {
        String userLiteral = "'" + (user == null ? "embedded" : user.replace("'", "''")) + "'";
        String substituted = CURRENT_USER_TOKEN.matcher(expression)
                .replaceAll(Matcher.quoteReplacement(userLiteral));
        String tenantLiteral = "'" + (tenant == null ? "" : tenant.replace("'", "''")) + "'";
        return CURRENT_TENANT_TOKEN.matcher(substituted)
                .replaceAll(Matcher.quoteReplacement(tenantLiteral));
    }

    private static String stripTerminator(String sql) {
        String stripped = sql.trim();
        while (stripped.endsWith(";")) {
            stripped = stripped.substring(0, stripped.length() - 1).trim();
        }
        return stripped;
    }

    private static int skipWhitespace(String sql, int pos) {
        while (pos < sql.length() && Character.isWhitespace(sql.charAt(pos))) {
            pos++;
        }
        return pos;
    }

    private static boolean startsWithKeyword(String sql, String keyword) {
        String trimmed = sql.trim();
        return trimmed.length() >= keyword.length()
                && trimmed.regionMatches(true, 0, keyword, 0, keyword.length())
                && (trimmed.length() == keyword.length()
                    || !isIdentifierPart(trimmed.charAt(keyword.length())));
    }

    private static boolean isIdentifierPart(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '$';
    }

    private static boolean keywordAt(String sql, int pos, String keyword) {
        int end = pos + keyword.length();
        return end <= sql.length()
                && sql.regionMatches(true, pos, keyword, 0, keyword.length())
                && (pos == 0 || !isIdentifierPart(sql.charAt(pos - 1)))
                && (end == sql.length() || !isIdentifierPart(sql.charAt(end)));
    }

    private static int findTopLevelKeyword(String sql, String keyword) {
        int depth = 0;
        int i = 0;
        while (i < sql.length()) {
            char c = sql.charAt(i);
            if (c == '\'' || c == '"') {
                i = skipQuoted(sql, i, c);
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (depth == 0 && keywordAt(sql, i, keyword)) {
                return i;
            }
            i++;
        }
        return -1;
    }

    private static int skipQuoted(String sql, int start, char quote) {
        int i = start + 1;
        while (i < sql.length()) {
            if (sql.charAt(i) == quote) {
                if (i + 1 < sql.length() && sql.charAt(i + 1) == quote) {
                    i += 2;
                } else {
                    return i;
                }
            } else {
                i++;
            }
        }
        return sql.length() - 1;
    }

    private static String readIdentifier(String sql, int start) {
        int pos = skipWhitespace(sql, start);
        if (pos >= sql.length()) {
            return null;
        }
        if (sql.charAt(pos) == '"') {
            return readQuotedIdentifier(sql, pos + 1);
        }
        int end = pos;
        while (end < sql.length() && isIdentifierPart(sql.charAt(end))) {
            end++;
        }
        return end > pos ? sql.substring(pos, end) : null;
    }

    private static String readQuotedIdentifier(String sql, int start) {
        StringBuilder quoted = new StringBuilder();
        int i = start;
        while (i < sql.length()) {
            char c = sql.charAt(i);
            if (c == '"') {
                if (i + 1 < sql.length() && sql.charAt(i + 1) == '"') {
                    quoted.append('"');
                    i += 2;
                } else {
                    return quoted.toString();
                }
            } else {
                quoted.append(c);
                i++;
            }
        }
        return quoted.toString();
    }
}
