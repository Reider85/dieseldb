package diesel;

import diesel.cte.CteRegistry;

/**
 * Prompt4 #76: wrapper around a statement that had a leading WITH clause. It
 * carries the scope chain so the database can activate it for the whole
 * statement execution (including nested subqueries and INSERT..SELECT).
 */
 record CteQuery(Query<Object> inner, String innerSql, CteRegistry registry) implements Query<Object> {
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
