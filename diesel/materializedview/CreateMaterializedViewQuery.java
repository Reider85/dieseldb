package diesel.materializedview;

import diesel.Database;
import diesel.Query;
import diesel.Table;

/** Parsed {@code CREATE MATERIALIZED VIEW name [REFRESH ...] AS SELECT ...} statement. */
public final class CreateMaterializedViewQuery implements Query<Void> {

    private final String viewName;
    private final String selectSql;
    private final RefreshPolicy policy;
    private final String refreshInterval;

    public CreateMaterializedViewQuery(String viewName, String selectSql) {
        this(viewName, selectSql, RefreshPolicy.MANUAL, null);
    }

    public CreateMaterializedViewQuery(String viewName, String selectSql,
                                       RefreshPolicy policy, String refreshInterval) {
        this.viewName = viewName;
        this.selectSql = selectSql;
        this.policy = policy == null ? RefreshPolicy.MANUAL : policy;
        this.refreshInterval = refreshInterval;
    }

    public String getViewName() {
        return viewName;
    }

    public String getSelectSql() {
        return selectSql;
    }

    public RefreshPolicy getPolicy() {
        return policy;
    }

    public String getRefreshInterval() {
        return refreshInterval;
    }

    @Override
    public Void execute(Table table) {
        throw new UnsupportedOperationException("CREATE MATERIALIZED VIEW requires a Database context");
    }

    @Override
    public Void execute(Database database, long txid) {
        database.createMaterializedView(this);
        return null;
    }

    @Override
    public Table extractTableForQuery(Database database, long txid) {
        return database.getTable(viewName);
    }
}
