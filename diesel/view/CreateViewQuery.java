package diesel.view;

import diesel.Database;
import diesel.Query;
import diesel.Table;

public final class CreateViewQuery implements Query<Void> {

    private final String viewName;
    private final String selectSql;
    private final boolean orReplace;

    public CreateViewQuery(String viewName, String selectSql, boolean orReplace) {
        this.viewName = viewName;
        this.selectSql = selectSql;
        this.orReplace = orReplace;
    }

    public String getViewName() {
        return viewName;
    }

    public String getSelectSql() {
        return selectSql;
    }

    public boolean isOrReplace() {
        return orReplace;
    }

    @Override
    public Void execute(Table table) {
        throw new UnsupportedOperationException("CREATE VIEW requires a Database context");
    }

    @Override
    public Void execute(Database database, long txid) {
        database.createView(this);
        return null;
    }
}
