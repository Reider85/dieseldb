package diesel.optimizer;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class SubqueryUnnester {
    private static final Pattern SELECT_FROM_WHERE = Pattern.compile(
            "(?is)^\\s*SELECT\\s+(.+?)\\s+FROM\\s+(.+?)\\s+WHERE\\s+(.+?)\\s*$");
    private static final Pattern QUALIFIED_EQUALITY = Pattern.compile(
            "(?i)(?:^|\\s)(AND\\s+)?([A-Za-z_][A-Za-z0-9_]*(?:\\.[A-Za-z_][A-Za-z0-9_]*)?)"
                    + "\\s*=\\s*([A-Za-z_][A-Za-z0-9_]*(?:\\.[A-Za-z_][A-Za-z0-9_]*)?)(?=\\s|$)");
    private static final Pattern SIMPLE_COLUMN = Pattern.compile(
            "(?i)[A-Za-z_][A-Za-z0-9_]*(?:\\.[A-Za-z_][A-Za-z0-9_]*)?");
    private static final Pattern UNSAFE_CLAUSE = Pattern.compile(
            "(?i)\\b(DISTINCT|GROUP|HAVING|ORDER|LIMIT|OFFSET|UNION|COUNT|SUM|AVG|MIN|MAX)\\b|\\(SELECT");

    private SubqueryUnnester() {
    }

    public static Correlation detect(String subQuerySql) {
        if (subQuerySql == null) {
            return null;
        }
        String sql = stripOuterParentheses(subQuerySql.trim());
        Matcher selectFromWhere = SELECT_FROM_WHERE.matcher(sql);
        if (!selectFromWhere.matches()) {
            return null;
        }
        String projection = selectFromWhere.group(1).trim();
        String fromPart = selectFromWhere.group(2).trim();
        String where = selectFromWhere.group(3).trim();
        if (!SIMPLE_COLUMN.matcher(projection).matches() || UNSAFE_CLAUSE.matcher(sql).find()) {
            return null;
        }

        Matcher equality = QUALIFIED_EQUALITY.matcher(where);
        while (equality.find()) {
            String left = equality.group(2);
            String right = equality.group(3);
            boolean leftQualified = left.indexOf('.') >= 0;
            boolean rightQualified = right.indexOf('.') >= 0;
            if (leftQualified == rightQualified) {
                continue;
            }
            String outer = leftQualified ? left : right;
            String inner = leftQualified ? right : left;
            String outerQualifier = outer.substring(0, outer.indexOf('.'));
            String cleanedWhere = cleanWhere(where.substring(0, equality.start()) + where.substring(equality.end()));
            if (cleanedWhere.isEmpty() || Pattern.compile("(?i)\\b" + Pattern.quote(outerQualifier) + "\\s*\\.")
                    .matcher(cleanedWhere).find()) {
                continue;
            }
            String decorrelated = "SELECT " + projection + ", " + inner + " FROM " + fromPart
                    + " WHERE " + cleanedWhere;
            return new Correlation(outer, inner, decorrelated);
        }
        return null;
    }

    public static String describe(Correlation correlation) {
        if (correlation == null) {
            return "";
        }
        return "Unnested semi-join: " + correlation.outerReference() + " = " + correlation.innerColumn()
                + " (inner scan executed once)";
    }

    private static String cleanWhere(String raw) {
        String cleaned = raw.trim();
        cleaned = cleaned.replaceAll("(?i)^\\s*AND\\s+", "");
        cleaned = cleaned.replaceAll("(?i)\\s+AND\\s*$", "");
        cleaned = cleaned.replaceAll("(?i)\\s+AND\\s+AND\\s+", " AND ");
        return cleaned.trim();
    }

    private static String stripOuterParentheses(String sql) {
        String result = sql;
        while (result.startsWith("(") && result.endsWith(")")) {
            result = result.substring(1, result.length() - 1).trim();
        }
        return result;
    }

    public record Correlation(String outerReference, String innerColumn, String decorrelatedSql) {
    }
}
