package diesel.view;

import diesel.Database;
import diesel.Query;
import diesel.Table;

public record DropViewQuery(String viewName, boolean ifExists) implements Query<Void> {
    public String getViewName() {
        return viewName;
    }

    public boolean isIfExists() {
        return ifExists;
    }

    @Override
    public Void execute(Table table) {
        throw new UnsupportedOperationException("DROP VIEW requires a Database context");
    }

    @Override
    public Void execute(Database database, long txid) {
        database.dropView(this);
        return null;
    }
}
