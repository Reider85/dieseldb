package diesel.trigger;

import java.util.EnumSet;
import java.util.Set;

/** Definition of a row-level BEFORE trigger (prompt4 #97, R3-028). */
public final class Trigger {
    public enum Event { INSERT, UPDATE }

    private final String name;
    private final String tableName;
    private final Set<Event> events;
    private final String bodySql;

    public Trigger(String name, String tableName, Set<Event> events, String bodySql) {
        this.name = name;
        this.tableName = tableName;
        this.events = events == null || events.isEmpty()
                ? EnumSet.noneOf(Event.class) : EnumSet.copyOf(events);
        this.bodySql = bodySql;
    }

    public String getName() {
        return name;
    }

    public String getTableName() {
        return tableName;
    }

    public Set<Event> getEvents() {
        return EnumSet.copyOf(events);
    }

    public String getBodySql() {
        return bodySql;
    }

    public boolean firesOn(Event event) {
        return events.contains(event);
    }

    public String describe() {
        StringBuilder text = new StringBuilder("BEFORE ");
        boolean first = true;
        for (Event event : Event.values()) {
            if (!events.contains(event)) {
                continue;
            }
            if (!first) {
                text.append(" OR ");
            }
            text.append(event.name());
            first = false;
        }
        return text.append(" ON ").append(tableName).append(" FOR EACH ROW EXECUTE ")
                .append(bodySql).toString();
    }
}
