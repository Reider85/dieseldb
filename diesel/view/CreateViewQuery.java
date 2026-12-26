package diesel.view;

import diesel.Database;
import diesel.Query;
import diesel.Table;

public record CreateViewQuery(String viewName, String selectSql, boolean orReplace) implements Query<Void> {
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
