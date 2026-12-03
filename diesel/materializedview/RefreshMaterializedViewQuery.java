package diesel.materializedview;

import diesel.Database;
import diesel.Query;
import diesel.Table;

/** Parsed {@code REFRESH MATERIALIZED VIEW name} statement. */
public final class RefreshMaterializedViewQuery implements Query<Void> {

    private final String viewName;

    public RefreshMaterializedViewQuery(String viewName) {
        this.viewName = viewName;
    }

    public String getViewName() {
        return viewName;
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
