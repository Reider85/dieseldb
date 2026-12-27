package diesel.view;

final class ViewSql {

    record CheckOption(String sql, boolean enabled) {}

    private ViewSql() {
    }

    static CheckOption stripCheckOption(String sql) {
        if (sql == null) {
            return new CheckOption(null, false);
        }
        String candidate = stripTerminator(sql);
        int pos = findTopLevel(candidate, "WITH");
        while (pos >= 0) {
            int check = skipWhitespace(candidate, pos + "WITH".length());
            if (isKeywordAt(candidate, check, "CHECK")) {
                int option = skipWhitespace(candidate, check + "CHECK".length());
                if (isKeywordAt(candidate, option, "OPTION")
                        && skipWhitespace(candidate, option + "OPTION".length()) == candidate.length()) {
                    return new CheckOption(candidate.substring(0, pos).trim(), true);
                }
            }
            pos = findTopLevel(candidate, pos + "WITH".length(), "WITH");
        }
        return new CheckOption(candidate, false);
    }

    static String stripTerminator(String sql) {
        String result = sql.trim();
        while (result.endsWith(";")) {
            result = result.substring(0, result.length() - 1).trim();
        }
        return result;
    }

    static int findTopLevel(String sql, String keyword) {
        return findTopLevel(sql, 0, keyword);
    }

    static int findTopLevel(String sql, int from, String keyword) {
        int depth = 0;
        int i = Math.max(0, from);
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

    static boolean isKeywordAt(String sql, int index, String keyword) {
        if (index < 0 || index > 0
                && (Character.isLetterOrDigit(sql.charAt(index - 1)) || sql.charAt(index - 1) == '_')) {
            return false;
        }
        int end = index + keyword.length();
        if (end > sql.length() || !sql.regionMatches(true, index, keyword, 0, keyword.length())) {
            return false;
        }
        return end == sql.length()
                || !(Character.isLetterOrDigit(sql.charAt(end)) || sql.charAt(end) == '_');
    }

    static int skipWhitespace(String sql, int pos) {
        while (pos < sql.length() && Character.isWhitespace(sql.charAt(pos))) {
            pos++;
        }
        return pos;
    }

    static int readIdentifierEnd(String sql, int start) {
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

    static String readIdentifier(String sql, int start) {
        int end = readIdentifierEnd(sql, start);
        if (end <= start) {
            return null;
        }
        String token = sql.substring(start, end);
        return token.startsWith("\"") ? token.substring(1, token.length() - 1) : token;
    }

    static boolean startsWithKeyword(String sql, String keyword) {
        return sql.length() >= keyword.length()
                && sql.regionMatches(true, 0, keyword, 0, keyword.length())
                && (sql.length() == keyword.length()
                    || !(Character.isLetterOrDigit(sql.charAt(keyword.length()))
                        || sql.charAt(keyword.length()) == '_'));
    }
}
