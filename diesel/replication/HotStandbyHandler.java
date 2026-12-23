package diesel.replication;

import java.util.Locale;
import java.util.Set;

/**
 * Write-rejection gate for a hot-standby database (prompt4 #58, R3-016
 * step 1/5).
 *
 * <p>In hot standby mode the replica serves read-only traffic: SELECT (and
 * other read statements) execute normally, while every data/DDL mutation is
 * rejected before parsing. The gate lives on the public {@code Database}
 * entry points ({@code executeQuery} family), so embedded, server, libpq and
 * prepared-statement paths all hit the same check; the replication apply
 * pipeline bypasses it by design — it writes through the engine's
 * {@code PitrSink} hooks, not through SQL.
 *
 * <p>Classification is the first significant keyword of the statement (leading
 * comments and whitespace are skipped). Anything not explicitly listed as a
 * read is treated as a write — fail-closed, so new write statements cannot
 * slip through unnoticed.
 */
public final class HotStandbyHandler {

    /** First keywords of statements allowed on a hot standby. */
    private static final Set<String> READ_KEYWORDS = Set.of(
            "SELECT",
            "WITH",       // CTE selects (DieselDB has no data-modifying CTE)
            "SHOW",
            "EXPLAIN",
            "DESCRIBE",
            "VALUES",
            "TABLE",      // TABLE t — plain read form
            "SET",        // session-local no-op on a replica
            "BEGIN",
            "START",      // START TRANSACTION
            "COMMIT",
            "ROLLBACK",
            "SAVEPOINT",
            "RELEASE",
            "ANALYZE",    // read-only maintenance
            "CHECK"       // consistency check if ever added
    );

    private HotStandbyHandler() {
        throw new AssertionError("Utility class, do not instantiate");
    }

    /**
     * Returns true when the statement is a write (mutation or DDL) that must
     * be rejected on a hot standby.
     *
     * @param query the SQL text (null-safe: null is treated as a write)
     * @return true when the statement must be rejected
     */
    public static boolean isWrite(String query) {
        String keyword = firstKeyword(query);
        return keyword == null || !READ_KEYWORDS.contains(keyword);
    }

    /**
     * Throws when the statement is not allowed on a hot standby.
     *
     * @param query the SQL text
     * @throws IllegalStateException with a PostgreSQL-style read-only error
     *         message when the statement is a write
     */
    public static void checkAllowed(String query) {
        if (isWrite(query)) {
            String keyword = firstKeyword(query);
            String shown = keyword == null ? "statement" : keyword;
            throw new IllegalStateException(
                    "cannot execute " + shown + " in hot standby mode: the replica is read-only");
        }
    }

    /**
     * Extracts the leading SQL keyword in uppercase, skipping whitespace and
     * {@code --}/{@code /*} comments.
     *
     * @param query the SQL text
     * @return the uppercased first word, or null for blank/comment-only input
     */
    static String firstKeyword(String query) {
        if (query == null) {
            return null;
        }
        int start = skipTrivia(query);
        if (start < 0) {
            return null;
        }
        int end = keywordEnd(query, start);
        if (start == end) {
            return null;
        }
        return query.substring(start, end).toUpperCase(Locale.ROOT);
    }

    /** Returns the index of the first non-trivia character, or -1 for blank/comment-only input. */
    private static int skipTrivia(String query) {
        int i = 0;
        int n = query.length();
        while (i < n) {
            if (Character.isWhitespace(query.charAt(i))) {
                i++;
            } else if (query.startsWith("--", i) || query.startsWith("/*", i)) {
                i = skipComment(query, i);
                if (i < 0) {
                    return -1; // unterminated comment runs to end of input
                }
            } else {
                return i;
            }
        }
        return -1;
    }

    /** Returns the index just past a leading line or block comment, or -1 if unterminated. */
    private static int skipComment(String query, int start) {
        if (query.startsWith("--", start)) {
            int nl = query.indexOf('\n', start + 2);
            return nl < 0 ? -1 : nl + 1;
        }
        int end = query.indexOf("*/", start + 2);
        return end < 0 ? -1 : end + 2;
    }

    /** Returns the index just past the leading identifier characters starting at {@code start}. */
    private static int keywordEnd(String query, int start) {
        int i = start;
        int n = query.length();
        while (i < n && (Character.isLetterOrDigit(query.charAt(i))
                || query.charAt(i) == '_')) {
            i++;
        }
        return i;
    }
}
