package diesel.materializedview;

import diesel.Database;
import diesel.Query;
import diesel.Table;

/** Parsed {@code REFRESH MATERIALIZED VIEW name [CONCURRENTLY]} statement. */
public final class RefreshMaterializedViewQuery implements Query<Void> {

    private final String viewName;
    private final boolean concurrent;

    public RefreshMaterializedViewQuery(String viewName) {
        this(viewName, false);
    }

    public RefreshMaterializedViewQuery(String viewName, boolean concurrent) {
        this.viewName = viewName;
        this.concurrent = concurrent;
    }

    public String getViewName() {
        return viewName;
    }

    public boolean isConcurrent() {
        return concurrent;
    }

    @Override
    public Void execute(Table table) {
        throw new UnsupportedOperationException("REFRESH MATERIALIZED VIEW requires a Database context");
    }

    @Override
    public Void execute(Database database, long txid) {
        database.refreshMaterializedView(this);
        return null;
    }

    @Override
    public Table extractTableForQuery(Database database, long txid) {
        return database.getTable(viewName);
    }
}
