package diesel.setop;

import diesel.SqlKeywords;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class SetOperationParser {
    private static final Pattern INTEGER_ARGUMENT = Pattern.compile("^\\s*(\\d+)");

    private SetOperationParser() {
    }

    public static boolean containsSetOperation(String sql) {
        if (sql == null || sql.isBlank()) {
            return false;
        }
        String candidate = unwrapWholeExpression(stripTrailingSemicolon(sql.trim()));
        if (startsWithKeyword(candidate, "WITH")) {
            return false;
        }
        return findTopLevelKeyword(candidate, "UNION") >= 0
                || findTopLevelKeyword(candidate, "INTERSECT") >= 0
                || findTopLevelKeyword(candidate, "EXCEPT") >= 0;
    }

    public static ParsedSetOperation parse(String sql) {
        if (!containsSetOperation(sql)) {
            throw new IllegalArgumentException("Query does not contain a top-level set operation");
        }
        String text = unwrapWholeExpression(stripTrailingSemicolon(sql.trim()));
        List<SetOperationToken> tokens = collectTokens(text);
        List<String> branches = new ArrayList<>();
        List<SetOperationPrecedence.Expression> expressions = new ArrayList<>();
        List<Boolean> distinct = new ArrayList<>();
        List<SetOperator> operators = new ArrayList<>();
        int cursor = collectBranches(text, tokens, sql, branches, expressions, distinct, operators);
        String tail = text.substring(cursor).trim();
        if (tail.isEmpty()) {
            throw new IllegalArgumentException("Empty SELECT after set operation in " + sql);
        }
        TailClauses clauses = parseTailClauses(tail);
        String lastBranch = clauses.peelFrom() < tail.length()
                ? tail.substring(0, clauses.peelFrom()).trim() : tail;
        if (lastBranch.isEmpty()) {
            throw new IllegalArgumentException("Empty SELECT after set operation in " + sql);
        }
        SetOperationToken lastToken = tokens.isEmpty() ? null : tokens.get(tokens.size() - 1);
        addBranch(lastBranch, lastToken, branches, expressions, distinct, operators);
        return new ParsedSetOperation(new ParsedSetOperation.Spec(branches, distinct, operators,
                SetOperationPrecedence.build(expressions, operators, distinct),
                extractColumnNames(branches.get(0)), clauses.orderBy(), clauses.limit(), clauses.offset()));
    }

    private record TailClauses(List<SortKey> orderBy, Integer limit, Integer offset, int peelFrom) {
    }

    private static List<SetOperationToken> collectTokens(String text) {
        List<SetOperationToken> tokens = new ArrayList<>();
        for (SetOperator operator : SetOperator.values()) {
            for (int position : findAllTopLevelKeyword(text, operator.name())) {
                tokens.add(createToken(text, position, operator));
            }
        }
        tokens.sort(Comparator.comparingInt(SetOperationToken::position));
        return tokens;
    }

    private static SetOperationToken createToken(String text, int position, SetOperator operator) {
        int after = skipWhitespace(text, position + operator.name().length());
        boolean tokenDistinct = true;
        if (matchesKeyword(text, after, "ALL")) {
            tokenDistinct = false;
            after += "ALL".length();
        } else if (matchesKeyword(text, after, SqlKeywords.DISTINCT)) {
            after += SqlKeywords.DISTINCT.length();
        }
        return new SetOperationToken(position, operator, tokenDistinct, after);
    }

    private static int collectBranches(String text, List<SetOperationToken> tokens, String sql,
                                       List<String> branches,
                                       List<SetOperationPrecedence.Expression> expressions,
                                       List<Boolean> distinct, List<SetOperator> operators) {
        int cursor = 0;
        for (int tokenIndex = 0; tokenIndex < tokens.size(); tokenIndex++) {
            SetOperationToken token = tokens.get(tokenIndex);
            String branch = text.substring(cursor, token.position()).trim();
            if (branch.isEmpty()) {
                throw new IllegalArgumentException("Empty SELECT before " + token.operator() + " in " + sql);
            }
            SetOperationToken preceding = tokenIndex == 0 ? null : tokens.get(tokenIndex - 1);
            addBranch(branch, preceding, branches, expressions, distinct, operators);
            cursor = token.cursorAfterModifier();
        }
        return cursor;
    }

    private static void addBranch(String branch, SetOperationToken preceding, List<String> branches,
                                  List<SetOperationPrecedence.Expression> expressions,
                                  List<Boolean> distinct, List<SetOperator> operators) {
        branches.add(stripOuterParentheses(branch));
        expressions.add(parseOperand(branch));
        distinct.add(preceding == null ? false : preceding.distinct());
        operators.add(preceding == null ? null : preceding.operator());
    }

    private static TailClauses parseTailClauses(String tail) {
        int orderIndex = findTwoWordKeyword(tail, SqlKeywords.ORDER, SqlKeywords.BY);
        int limitIndex = findTopLevelKeyword(tail, SqlKeywords.LIMIT);
        int offsetIndex = findTopLevelKeyword(tail, SqlKeywords.OFFSET);
        List<SortKey> orderBy = List.of();
        Integer limit = null;
        Integer offset = null;
        int peelFrom = tail.length();
        if (orderIndex >= 0) {
            int end = clauseEnd(tail, orderIndex + "ORDER BY".length(), limitIndex, offsetIndex);
            orderBy = parseOrderBy(tail.substring(orderIndex + "ORDER BY".length(), end));
            peelFrom = Math.min(peelFrom, orderIndex);
        }
        if (limitIndex >= 0) {
            int end = clauseEnd(tail, limitIndex + SqlKeywords.LIMIT.length(), orderIndex, offsetIndex);
            limit = parseIntegerArgument(tail.substring(limitIndex + SqlKeywords.LIMIT.length(), end), SqlKeywords.LIMIT);
            peelFrom = Math.min(peelFrom, limitIndex);
        }
        if (offsetIndex >= 0) {
            int end = clauseEnd(tail, offsetIndex + SqlKeywords.OFFSET.length(), orderIndex, limitIndex);
            offset = parseIntegerArgument(tail.substring(offsetIndex + SqlKeywords.OFFSET.length(), end), SqlKeywords.OFFSET);
            peelFrom = Math.min(peelFrom, offsetIndex);
        }
        return new TailClauses(orderBy, limit, offset, peelFrom);
    }

    private static SetOperationPrecedence.Expression parseOperand(String sql) {
        String operand = stripOuterParentheses(sql);
        if (operand.isEmpty()) {
            throw new IllegalArgumentException("Empty SELECT in set operation: " + sql);
        }
        if (containsSetOperation(operand)) {
            return parse(operand).getExpression();
        }
        return new SetOperationPrecedence.SelectOperand(operand);
    }

    private static List<SortKey> parseOrderBy(String clause) {
        List<SortKey> keys = new ArrayList<>();
        for (String item : splitTopLevelCommas(clause)) {
            String part = item.trim();
            if (part.isEmpty()) {
                continue;
            }
            boolean ascending = true;
            if (endsWithKeyword(part, "DESC")) {
                ascending = false;
                part = part.substring(0, part.length() - "DESC".length()).trim();
            } else if (endsWithKeyword(part, "ASC")) {
                part = part.substring(0, part.length() - "ASC".length()).trim();
            }
            String column = lastIdentifier(part);
            if (column.isEmpty()) {
                throw new IllegalArgumentException("Invalid ORDER BY item in set operation: " + item);
            }
            keys.add(new SortKey(column, ascending));
        }
        if (keys.isEmpty()) {
            throw new IllegalArgumentException("Empty ORDER BY in set operation");
        }
        return List.copyOf(keys);
    }

    private static List<String> extractColumnNames(String branch) {
        String text = branch.trim();
        if (!startsWithKeyword(text, "SELECT")) {
            return List.of();
        }
        int end = text.length();
        for (String keyword : List.of(SqlKeywords.FROM, SqlKeywords.WHERE, SqlKeywords.GROUP,
                SqlKeywords.HAVING, "WINDOW", SqlKeywords.ORDER, SqlKeywords.LIMIT, SqlKeywords.OFFSET)) {
            int index = findTopLevelKeyword(text, keyword);
            if (index >= 0 && index < end) {
                end = index;
            }
        }
        String projection = text.substring("SELECT".length(), end).trim();
        if (startsWithKeyword(projection, SqlKeywords.DISTINCT)) {
            projection = projection.substring(SqlKeywords.DISTINCT.length()).trim();
        }
        List<String> names = new ArrayList<>();
        for (String item : splitTopLevelCommas(projection)) {
            String part = item.trim();
            if (part.contains("*")) {
                return List.of();
            }
            int asIndex = findTopLevelKeyword(part, "AS");
            String name = asIndex >= 0 ? lastIdentifier(part.substring(asIndex + "AS".length())) : lastIdentifier(part);
            names.add(name);
        }
        return names.isEmpty() ? List.of() : List.copyOf(names);
    }

    private static boolean startsWithKeyword(String sql, String keyword) {
        return sql.length() >= keyword.length()
                && sql.regionMatches(true, 0, keyword, 0, keyword.length())
                && (sql.length() == keyword.length() || !isWordPart(sql.charAt(keyword.length())));
    }

    private static boolean endsWithKeyword(String sql, String keyword) {
        int start = sql.length() - keyword.length();
        return start >= 0
                && sql.regionMatches(true, start, keyword, 0, keyword.length())
                && (start == 0 || Character.isWhitespace(sql.charAt(start - 1)));
    }

    private static String lastIdentifier(String text) {
        int end = text.length();
        while (end > 0 && Character.isWhitespace(text.charAt(end - 1))) {
            end--;
        }
        if (end == 0) {
            return "";
        }
        char last = text.charAt(end - 1);
        if (last == '"') {
            int start = text.lastIndexOf('"', end - 2);
            return start >= 0 ? text.substring(start + 1, end - 1) : "";
        }
        int start = end;
        while (start > 0 && isWordPart(text.charAt(start - 1))) {
            start--;
        }
        return text.substring(start, end);
    }

    private static List<String> splitTopLevelCommas(String text) {
        List<String> parts = new ArrayList<>();
        int depth = 0;
        boolean singleQuote = false;
        boolean doubleQuote = false;
        int start = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '\'' && !doubleQuote) {
                singleQuote = !singleQuote;
            } else if (c == '"' && !singleQuote) {
                doubleQuote = !doubleQuote;
            } else if (!singleQuote && !doubleQuote) {
                if (c == '(') {
                    depth++;
                } else if (c == ')') {
                    depth--;
                } else if (c == ',' && depth == 0) {
                    parts.add(text.substring(start, i));
                    start = i + 1;
                }
            }
        }
        parts.add(text.substring(start));
        return parts;
    }

    private static int findTopLevelKeyword(String sql, String keyword) {
        List<Integer> found = findAllTopLevelKeyword(sql, keyword);
        return found.isEmpty() ? -1 : found.get(0);
    }

    private static final class SqlScanner {
        private int depth;
        private boolean singleQuote;
        private boolean doubleQuote;

        /** Handles quotes and comments; returns the index to jump to, or -1 for an ordinary character. */
        private int skipTrivia(String sql, int i) {
            char c = sql.charAt(i);
            if (c == '\'' && !doubleQuote) {
                singleQuote = !singleQuote;
                return i;
            }
            if (c == '"' && !singleQuote) {
                doubleQuote = !doubleQuote;
                return i;
            }
            if (singleQuote || doubleQuote) {
                return i;
            }
            return commentEnd(sql, i);
        }

        /** Updates parenthesis depth; returns true when the character is a parenthesis. */
        private boolean updateDepth(char c) {
            if (c == '(') {
                depth++;
                return true;
            }
            if (c == ')') {
                depth--;
                return true;
            }
            return false;
        }

        private int keywordEnd(String sql, int i, String keyword) {
            if (depth == 0 && matchesKeyword(sql, i, keyword)) {
                return i + keyword.length() - 1;
            }
            return -1;
        }
    }

    private static int commentEnd(String sql, int i) {
        if (i + 1 >= sql.length()) {
            return -1;
        }
        char next = sql.charAt(i + 1);
        if (sql.charAt(i) == '-' && next == '-') {
            int newline = sql.indexOf('\n', i + 2);
            return newline < 0 ? sql.length() : newline;
        }
        if (sql.charAt(i) == '/' && next == '*') {
            int end = sql.indexOf("*/", i + 2);
            return end < 0 ? sql.length() : end + 1;
        }
        return -1;
    }

    private static List<Integer> findAllTopLevelKeyword(String sql, String keyword) {
        List<Integer> found = new ArrayList<>();
        SqlScanner scanner = new SqlScanner();
        int i = 0;
        while (i < sql.length()) {
            int triviaEnd = scanner.skipTrivia(sql, i);
            if (triviaEnd >= 0) {
                i = triviaEnd + 1;
                continue;
            }
            if (!scanner.updateDepth(sql.charAt(i))) {
                int keywordEnd = scanner.keywordEnd(sql, i, keyword);
                if (keywordEnd >= 0) {
                    found.add(i);
                    i = keywordEnd;
                }
            }
            i++;
        }
        return found;
    }

    private static int findTwoWordKeyword(String sql, String first, String second) {
        for (int index : findAllTopLevelKeyword(sql, first)) {
            int after = skipWhitespace(sql, index + first.length());
            if (matchesKeyword(sql, after, second)) {
                return index;
            }
        }
        return -1;
    }

    private static boolean matchesKeyword(String sql, int position, String keyword) {
        if (position < 0 || position + keyword.length() > sql.length()) {
            return false;
        }
        if (!sql.regionMatches(true, position, keyword, 0, keyword.length())) {
            return false;
        }
        if (position > 0 && isWordPart(sql.charAt(position - 1))) {
            return false;
        }
        int after = position + keyword.length();
        return after >= sql.length() || !isWordPart(sql.charAt(after));
    }

    private static int clauseEnd(String sql, int from, int... competingClauses) {
        int end = sql.length();
        for (int competing : competingClauses) {
            if (competing > from && competing < end) {
                end = competing;
            }
        }
        return end;
    }

    private static Integer parseIntegerArgument(String text, String clause) {
        Matcher matcher = INTEGER_ARGUMENT.matcher(text);
        if (!matcher.find()) {
            throw new IllegalArgumentException("Invalid " + clause + " argument in set operation: " + text);
        }
        return Integer.parseInt(matcher.group(1));
    }

    private static String stripTrailingSemicolon(String sql) {
        String result = sql;
        while (result.endsWith(";")) {
            result = result.substring(0, result.length() - 1).trim();
        }
        return result;
    }

    private static String unwrapWholeExpression(String sql) {
        String result = sql;
        while (true) {
            String next = unwrapOnce(result);
            if (next.equals(result)) {
                return result;
            }
            result = next;
        }
    }

    private static String unwrapOnce(String sql) {
        String text = sql.trim();
        if (!text.startsWith("(")) {
            return text;
        }
        int close = findMatchingClose(text);
        if (close < 0) {
            return text;
        }
        String suffix = text.substring(close + 1).trim();
        if (!suffix.isEmpty() && !startsWithClauseKeyword(suffix)) {
            return text;
        }
        return text.substring(1, close).trim() + (suffix.isEmpty() ? "" : " " + suffix);
    }

    private static int findMatchingClose(String text) {
        SqlScanner scanner = new SqlScanner();
        int i = 0;
        while (i < text.length()) {
            int triviaEnd = scanner.skipTrivia(text, i);
            if (triviaEnd >= 0) {
                i = triviaEnd + 1;
                continue;
            }
            if (scanner.updateDepth(text.charAt(i)) && scanner.depth == 0) {
                return i;
            }
            i++;
        }
        return -1;
    }

    private static boolean startsWithClauseKeyword(String sql) {
        return startsWithKeyword(sql, SqlKeywords.ORDER) || startsWithKeyword(sql, SqlKeywords.LIMIT)
                || startsWithKeyword(sql, SqlKeywords.OFFSET);
    }

    private static String stripOuterParentheses(String sql) {
        String result = sql.trim();
        while (result.startsWith("(") && result.endsWith(")")) {
            if (!wrapsWholeExpression(result)) {
                break;
            }
            result = result.substring(1, result.length() - 1).trim();
        }
        return result;
    }

    private static boolean wrapsWholeExpression(String text) {
        int depth = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
                if (depth == 0 && i < text.length() - 1) {
                    return false;
                }
            }
        }
        return depth == 0;
    }

    private static int skipWhitespace(String sql, int position) {
        while (position < sql.length() && Character.isWhitespace(sql.charAt(position))) {
            position++;
        }
        return position;
    }

    private static boolean isWordPart(char c) {
        return Character.isLetterOrDigit(c) || c == '_';
    }

    private record SetOperationToken(int position, SetOperator operator, boolean distinct,
                                     int cursorAfterModifier) {
    }

    public record SortKey(String column, boolean ascending) {
    }

    public static final class ParsedSetOperation {
        private final List<String> branches;
        private final List<Boolean> distinct;
        private final List<SetOperator> operators;
        private final SetOperationPrecedence.Expression expression;
        private final List<String> columnNames;
        private final List<SortKey> orderBy;
        private final Integer limit;
        private final Integer offset;

        private record Spec(List<String> branches, List<Boolean> distinct, List<SetOperator> operators,
                            SetOperationPrecedence.Expression expression, List<String> columnNames,
                            List<SortKey> orderBy, Integer limit, Integer offset) {
        }

        private ParsedSetOperation(Spec spec) {
            this.branches = List.copyOf(spec.branches());
            this.distinct = List.copyOf(spec.distinct());
            this.operators = Collections.unmodifiableList(new ArrayList<>(spec.operators()));
            this.expression = spec.expression();
            this.columnNames = List.copyOf(spec.columnNames());
            this.orderBy = List.copyOf(spec.orderBy());
            this.limit = spec.limit();
            this.offset = spec.offset();
        }

        public List<String> getBranches() {
            return branches;
        }

        public List<Boolean> getDistinct() {
            return distinct;
        }

        public List<SetOperator> getOperators() {
            return operators;
        }

        public SetOperationPrecedence.Expression getExpression() {
            return expression;
        }

        public List<String> getColumnNames() {
            return columnNames;
        }

        public List<SortKey> getOrderBy() {
            return orderBy;
        }

        public Integer getLimit() {
            return limit;
        }

        public Integer getOffset() {
            return offset;
        }
    }
}
