package diesel.cache;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Eligibility and dependency helper for the SELECT result cache (prompt4 #154).
 *
 * <p>{@link #isCacheable(String)} rejects statements whose result is not a
 * pure function of the table rows: non-SELECT statements, queries touching
 * volatile/session-dependent functions (sequences, {@code NOW()},
 * {@code RANDOM()}, {@code CURRENT_USER}, {@code CURRENT_TENANT}, ...) and
 * queries against internal {@code DIESEL_*} system tables. RLS-injected SQL is
 * rewritten before the cache key is built, so a policy-bearing statement gets
 * its own key; masking is re-applied on every cache hit by the caller.
 *
 * <p>{@link #dependentTables(String)} scans the normalized SQL token stream
 * for the identifiers following {@code FROM} (including comma-separated table
 * lists) and {@code JOIN}, descending into subqueries. The returned names are
 * matched case-insensitively against the table names reported by DML.
 */
public final class CacheInvalidator {

    private static final Pattern VOLATILE_TOKEN = Pattern.compile(
            "(?i)\\b(NEXTVAL|CURRVAL|NOW|RANDOM|CURRENT_USER|CURRENT_TENANT|CURRENT_TIMESTAMP|"
                    + "CURRENT_DATE|GEN_RANDOM_UUID|UUIDV7|GEN_RANDOM_UUID_V7)\\b");
    private static final Pattern SYSTEM_TABLE_TOKEN = Pattern.compile("(?i)\\bDIESEL_[A-Z0-9_]+");

    private static final Set<String> FROM_LIST_TERMINATORS = Set.of(
            "WHERE", "GROUP", "ORDER", "HAVING", "LIMIT", "OFFSET", "UNION", "INTERSECT",
            "EXCEPT", "ON", "USING", "SET", "VALUES", "WINDOW", "INTO", "RETURNING", "JOIN",
            "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "OUTER", "NATURAL", "FOR", "SELECT");

    private CacheInvalidator() {
    }

    /**
     * @param sql the SELECT text (normalized or original)
     * @return true when the statement is a plain, side-effect-free SELECT that
     *         may be served from the result cache
     */
    public static boolean isCacheable(String sql) {
        if (sql == null) {
            return false;
        }
        String trimmed = sql.trim();
        if (trimmed.length() < 6 || !trimmed.substring(0, 6).equalsIgnoreCase("SELECT")) {
            return false;
        }
        if (VOLATILE_TOKEN.matcher(trimmed).find()) {
            return false;
        }
        return !SYSTEM_TABLE_TOKEN.matcher(trimmed).find();
    }

    /**
     * Extracts the table names a normalized SELECT depends on so a per-table
     * invalidation can drop exactly the results affected by a DML statement.
     *
     * @param normalizedSql the literal-free normalized SQL key
     * @return the referenced table names (possibly empty)
     */
    public static Set<String> dependentTables(String normalizedSql) {
        Set<String> tables = new LinkedHashSet<>();
        if (normalizedSql == null) {
            return tables;
        }
        List<String> tokens = splitTokens(normalizedSql);
        int i = 0;
        while (i < tokens.size()) {
            String upper = tokens.get(i).toUpperCase(Locale.ROOT);
            if ("FROM".equals(upper)) {
                i = collectFromList(tokens, i + 1, tables) - 1;
            } else if ("JOIN".equals(upper)) {
                int next = skipTableDecorators(tokens, i + 1);
                addTable(tokens, next, tables);
            }
            i++;
        }
        return tables;
    }

    private static int collectFromList(List<String> tokens, int start, Set<String> tables) {
        int i = skipFromListPrefixes(tokens, start);
        if (i >= tokens.size() || !addTable(tokens, i, tables)) {
            return i;
        }
        i++;
        while (i < tokens.size()) {
            String token = tokens.get(i);
            if (!",".equals(token) && !token.endsWith(",")) {
                return i;
            }
            i = skipFromListPrefixes(tokens, i + 1);
            if (i >= tokens.size() || !addTable(tokens, i, tables)) {
                return i;
            }
            i++;
        }
        return i;
    }

    private static int skipFromListPrefixes(List<String> tokens, int start) {
        int i = start;
        while (i < tokens.size()) {
            String upper = tokens.get(i).toUpperCase(Locale.ROOT);
            if (!("LATERAL".equals(upper) || "ONLY".equals(upper) || ",".equals(upper))) {
                return i;
            }
            i++;
        }
        return i;
    }

    private static int skipTableDecorators(List<String> tokens, int start) {
        int i = start;
        while (i < tokens.size()) {
            String upper = tokens.get(i).toUpperCase(Locale.ROOT);
            if ("LATERAL".equals(upper) || "ONLY".equals(upper)) {
                i++;
                continue;
            }
            return i;
        }
        return i;
    }

    private static boolean addTable(List<String> tokens, int index, Set<String> tables) {
        if (index >= tokens.size()) {
            return false;
        }
        String token = tokens.get(index);
        if (token.startsWith("(")) {
            return false;
        }
        String upper = token.toUpperCase(Locale.ROOT);
        if (FROM_LIST_TERMINATORS.contains(upper)) {
            return false;
        }
        tables.add(unquote(token));
        return true;
    }

    private static String unquote(String identifier) {
        if (identifier.length() >= 2 && identifier.startsWith("\"") && identifier.endsWith("\"")) {
            return identifier.substring(1, identifier.length() - 1);
        }
        return identifier;
    }

    private static List<String> splitTokens(String sql) {
        List<String> tokens = new ArrayList<>();
        int length = sql.length();
        int i = 0;
        while (i < length) {
            while (i < length && Character.isWhitespace(sql.charAt(i))) {
                i++;
            }
            if (i >= length) {
                break;
            }
            int start = i;
            i = tokenEnd(sql, i);
            tokens.add(sql.substring(start, i));
        }
        return tokens;
    }

    private static int tokenEnd(String sql, int start) {
        int length = sql.length();
        int i = start;
        boolean inQuote = false;
        while (i < length) {
            char c = sql.charAt(i);
            if (c == '"') {
                inQuote = !inQuote;
                i++;
                continue;
            }
            if (!inQuote && Character.isWhitespace(c)) {
                return i;
            }
            i++;
        }
        return i;
    }
}
