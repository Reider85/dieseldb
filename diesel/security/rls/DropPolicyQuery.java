package diesel.security.rls;

import diesel.Database;
import diesel.Query;
import diesel.Table;

/** Parsed DROP POLICY <name> ON <table> statement (prompt4 #120). */
public final class DropPolicyQuery implements Query<Void> {

    private final String name;
    private final String table;

    public DropPolicyQuery(String name, String table) {
        if (name == null || name.isBlank() || table == null || table.isBlank()) {
            throw new IllegalArgumentException("DROP POLICY requires a name and a table");
        }
        this.name = name;
        this.table = table;
    }

    public String getName() {
        return name;
    }

    public String getTable() {
        return table;
    }

    @Override
    public Void execute(Table table) {
        throw new UnsupportedOperationException("DROP POLICY requires a Database context");
    }

    @Override
    public Void execute(Database database, long txid) {
        database.dropPolicy(this);
        return null;
    }
}
