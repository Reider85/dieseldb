package diesel;

import diesel.cte.CteRegistry;

/**
 * Prompt4 #76: wrapper around a statement that had a leading WITH clause. It
 * carries the scope chain so the database can activate it for the whole
 * statement execution (including nested subqueries and INSERT..SELECT).
 */
final class CteQuery implements Query<Object> {
    private final Query<Object> inner;
    private final String innerSql;
    private final CteRegistry registry;

    @SuppressWarnings("unchecked")
    CteQuery(Query<?> inner, String innerSql, CteRegistry registry) {
        this.inner = (Query<Object>) inner;
        this.innerSql = innerSql;
        this.registry = registry;
    }

    Query<Object> getInner() {
        return inner;
    }

    String getInnerSql() {
        return innerSql;
    }

    CteRegistry getRegistry() {
        return registry;
    }

    @Override
    public Object execute(Table table) {
        CteRegistry.push(registry);
        try {
            return inner.execute(table);
        } finally {
            CteRegistry.pop();
        }
    }
}
