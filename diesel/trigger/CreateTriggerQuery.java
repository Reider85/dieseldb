package diesel.trigger;

import diesel.Database;
import diesel.Query;
import diesel.Table;
import java.util.Set;

/** Parsed {@code CREATE TRIGGER ... BEFORE ... FOR EACH ROW EXECUTE ...} (prompt4 #97). */
public final class CreateTriggerQuery implements Query<Void> {
    private final String name;
    private final String tableName;
    private final Set<Trigger.Event> events;
    private final String bodySql;

    public CreateTriggerQuery(String name, String tableName, Set<Trigger.Event> events, String bodySql) {
        this.name = name;
        this.tableName = tableName;
        this.events = events;
        this.bodySql = bodySql;
    }

    public String getName() {
        return name;
    }

    public String getTableName() {
        return tableName;
    }

    public Set<Trigger.Event> getEvents() {
        return events;
    }

    public String getBodySql() {
        return bodySql;
    }

    @Override
    public Void execute(Table table) {
        table.getDatabase().createTrigger(this);
        return null;
    }

    @Override
    public Void execute(Database database, long txid) {
        database.createTrigger(this);
        return null;
    }

    @Override
    public Table extractTableForQuery(Database database, long txid) {
        return database.getTable(tableName);
    }
}
