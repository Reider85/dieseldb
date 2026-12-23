package diesel.view;

import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class UpdatableViewChecker {

    private static final String VIEW_PREFIX = "View ";

    public record ViewStructure(String baseTable, String where) {}

    private static final Pattern AGGREGATE = Pattern.compile(
            "(?i)\\b(?:COUNT|SUM|AVG|MIN|MAX)\\s*\\(");
    private static final Pattern BLOCKED = Pattern.compile(
            "(?i)\\b(?:DISTINCT|GROUP\\s+BY|HAVING|UNION|INTERSECT|EXCEPT|OVER|WITH)\\b");
    private static final String[] TAIL_CLAUSES = {"ORDER", "GROUP", "HAVING", "LIMIT", "OFFSET"};

    public ViewStructure check(ViewDefinition definition) {
        String name = definition == null ? "?" : definition.getViewName();
        if (definition == null) {
            throw new NonUpdatableViewException(VIEW_PREFIX + name + " is not updatable");
        }
        String sql = definition.getSelectSql();
        Set<String> sources = definition.getSourceTables();
        if (sources.size() != 1) {
            throw new NonUpdatableViewException(VIEW_PREFIX + name + " is not updatable: expected exactly "
                    + "one source table but found " + sources.size());
        }
        if (AGGREGATE.matcher(sql).find()) {
            throw new NonUpdatableViewException(VIEW_PREFIX + name + " is not updatable: aggregate function");
        }
        Matcher blocked = BLOCKED.matcher(sql);
        if (blocked.find()) {
            throw new NonUpdatableViewException(
                    VIEW_PREFIX + name + " is not updatable: " + blocked.group().toUpperCase(java.util.Locale.ROOT));
        }
        return new ViewStructure(sources.iterator().next(), extractWhere(sql));
    }

    static String extractWhere(String sql) {
        int start = ViewSql.findTopLevel(sql, "WHERE");
        if (start < 0) {
            return null;
        }
        int from = start + "WHERE".length();
        int end = sql.length();
        for (String clause : TAIL_CLAUSES) {
            int pos = ViewSql.findTopLevel(sql, from, clause);
            if (pos >= 0 && pos < end) {
                end = pos;
            }
        }
        return sql.substring(from, end).trim();
    }
}
