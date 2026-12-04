package diesel.view;

public final class ViewDmlRewriter {

    public record Rewrite(String sql, String viewName, String baseTable, String where, boolean checkOption) {}

    private enum Kind { INSERT, UPDATE, DELETE }

    private record Target(String name, int start, int end, Kind kind) {}

    private static final String T_INSERT = "INSERT";
    private static final String T_INTO = "INTO";
    private static final String T_UPDATE = "UPDATE";
    private static final String T_DELETE = "DELETE";
    private static final String T_FROM = "FROM";
    private static final String T_WHERE = "WHERE";
    private static final String[] TAIL_CLAUSES = {"ORDER", "GROUP", "HAVING", "LIMIT", "OFFSET"};

    private final ViewRegistry registry;
    private final UpdatableViewChecker checker = new UpdatableViewChecker();

    public ViewDmlRewriter(ViewRegistry registry) {
        this.registry = registry;
    }

    public Rewrite rewrite(String sql) {
        if (sql == null || registry.isEmpty()) {
            return null;
        }
        String candidate = ViewSql.stripTerminator(sql);
        Target target = parseTarget(candidate);
        if (target == null || !registry.isView(target.name())) {
            return null;
        }
        ViewDefinition definition = registry.getView(target.name());
        UpdatableViewChecker.ViewStructure structure = checker.check(definition);
        String rewritten = candidate.substring(0, target.start()) + structure.baseTable()
                + candidate.substring(target.end());
        if ((target.kind() == Kind.UPDATE || target.kind() == Kind.DELETE)
                && structure.where() != null && !structure.where().isBlank()) {
            rewritten = mergeViewWhere(rewritten, structure.where());
        }
        return new Rewrite(rewritten, definition.getViewName(), structure.baseTable(),
                structure.where(), definition.hasCheckOption());
    }

    private static Target parseTarget(String sql) {
        if (ViewSql.startsWithKeyword(sql, T_INSERT)) {
            int pos = ViewSql.skipWhitespace(sql, T_INSERT.length());
            if (!ViewSql.isKeywordAt(sql, pos, T_INTO)) {
                return null;
            }
            return readName(sql, ViewSql.skipWhitespace(sql, pos + T_INTO.length()), Kind.INSERT);
        }
        if (ViewSql.startsWithKeyword(sql, T_DELETE)) {
            int pos = ViewSql.skipWhitespace(sql, T_DELETE.length());
            if (!ViewSql.isKeywordAt(sql, pos, T_FROM)) {
                return null;
            }
            return readName(sql, ViewSql.skipWhitespace(sql, pos + T_FROM.length()), Kind.DELETE);
        }
        if (ViewSql.startsWithKeyword(sql, T_UPDATE)) {
            return readName(sql, ViewSql.skipWhitespace(sql, T_UPDATE.length()), Kind.UPDATE);
        }
        return null;
    }

    private static Target readName(String sql, int start, Kind kind) {
        if (start >= sql.length()) {
            return null;
        }
        String name = ViewSql.readIdentifier(sql, start);
        int end = ViewSql.readIdentifierEnd(sql, start);
        return name == null || end <= start ? null : new Target(name, start, end, kind);
    }

    private static String mergeViewWhere(String sql, String viewWhere) {
        int where = ViewSql.findTopLevel(sql, T_WHERE);
        if (where >= 0) {
            int insertAt = ViewSql.skipWhitespace(sql, where + T_WHERE.length());
            return sql.substring(0, insertAt) + "(" + viewWhere + ") AND " + sql.substring(insertAt);
        }
        int tail = sql.length();
        for (String clause : TAIL_CLAUSES) {
            int pos = ViewSql.findTopLevel(sql, clause);
            if (pos >= 0 && pos < tail) {
                tail = pos;
            }
        }
        return sql.substring(0, tail) + " WHERE (" + viewWhere + ")" + sql.substring(tail);
    }
}
