package diesel.trigger;

import diesel.Database;
import diesel.Query;
import diesel.Table;

/** Parsed {@code DROP TRIGGER [IF EXISTS] name [ON table]} (prompt4 #97). */
public record DropTriggerQuery(String name, String tableName, boolean ifExists) implements Query<Void> {
    public String getName() {
        return name;
    }

    public String getTableName() {
        return tableName;
    }

    public boolean isIfExists() {
        return ifExists;
    }

    @Override
    public Void execute(Table table) {
        table.getDatabase().dropTrigger(this);
        return null;
    }

    @Override
    public Void execute(Database database, long txid) {
        database.dropTrigger(this);
        return null;
    }

    @Override
    public Table extractTableForQuery(Database database, long txid) {
        return tableName == null ? null : database.getTable(tableName);
    }
}
