package diesel.security.rls;

import diesel.Database;
import diesel.Query;
import diesel.Table;

/** Parsed ALTER TABLE ... ENABLE|DISABLE ROW LEVEL SECURITY (prompt4 #119). */
public record AlterTableRlsQuery(String table, boolean enabled) implements Query<Void> {
    public String getTable() {
        return table;
    }

    public boolean isEnabled() {
        return enabled;
    }

    @Override
    public Void execute(Table table) {
        throw new UnsupportedOperationException("ALTER TABLE ... ROW LEVEL SECURITY requires a Database context");
    }

    @Override
    public Void execute(Database database, long txid) {
        database.setTableRls(this);
        return null;
    }
}
