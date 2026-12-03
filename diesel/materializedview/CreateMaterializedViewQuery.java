package diesel.materializedview;

import diesel.Database;
import diesel.Query;
import diesel.Table;

/** Parsed {@code CREATE MATERIALIZED VIEW name AS SELECT ...} statement. */
public final class CreateMaterializedViewQuery implements Query<Void> {

    private final String viewName;
    private final String selectSql;

    public CreateMaterializedViewQuery(String viewName, String selectSql) {
        this.viewName = viewName;
        this.selectSql = selectSql;
    }

    public String getViewName() {
        return viewName;
    }

    public String getSelectSql() {
        return selectSql;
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
