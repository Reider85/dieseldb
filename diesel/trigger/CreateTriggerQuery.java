package diesel.trigger;

import diesel.Database;
import diesel.Query;
import diesel.Table;
import java.util.Set;

/** Parsed {@code CREATE TRIGGER ... FOR EACH {ROW|STATEMENT} EXECUTE ...} (prompt4 #97/#98/#99). */
public final class CreateTriggerQuery implements Query<Void> {
    private final String name;
    private final String tableName;
    private final Set<Trigger.Event> events;
    private final String bodySql;
    private final Trigger.Timing timing;
    private final int priority;
    private final Trigger.Granularity granularity;

    public CreateTriggerQuery(String name, String tableName, Set<Trigger.Event> events, String bodySql) {
        this(name, tableName, events, bodySql, Trigger.Timing.BEFORE, 0);
    }

    public CreateTriggerQuery(String name, String tableName, Set<Trigger.Event> events, String bodySql,
                              Trigger.Timing timing, int priority) {
        this(name, tableName, events, bodySql, timing, priority, Trigger.Granularity.ROW);
    }

    public CreateTriggerQuery(String name, String tableName, Set<Trigger.Event> events, String bodySql,
                              Trigger.Timing timing, int priority, Trigger.Granularity granularity) {
        this.name = name;
        this.tableName = tableName;
        this.events = events;
        this.bodySql = bodySql;
        this.timing = timing;
        this.priority = priority;
        this.granularity = granularity;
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

    public Trigger.Timing getTiming() {
        return timing;
    }

    public int getPriority() {
        return priority;
    }

    public Trigger.Granularity getGranularity() {
        return granularity;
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
