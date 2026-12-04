package diesel.trigger;

import java.util.EnumSet;
import java.util.Set;

/** Definition of a row- or statement-level trigger (prompt4 #97/#98/#99, R3-028). */
public final class Trigger {
    public enum Event { INSERT, UPDATE, DELETE }
    public enum Timing { BEFORE, AFTER }
    public enum Granularity { ROW, STATEMENT }

    private final String name;
    private final String tableName;
    private final Set<Event> events;
    private final String bodySql;
    private final Timing timing;
    private final int priority;
    private final Granularity granularity;

    public Trigger(String name, String tableName, Set<Event> events, String bodySql) {
        this(name, tableName, events, bodySql, Timing.BEFORE, 0);
    }

    public Trigger(String name, String tableName, Set<Event> events, String bodySql,
                   Timing timing, int priority) {
        this(name, tableName, events, bodySql, timing, priority, Granularity.ROW);
    }

    public Trigger(String name, String tableName, Set<Event> events, String bodySql,
                   Timing timing, int priority, Granularity granularity) {
        this.name = name;
        this.tableName = tableName;
        this.events = events == null || events.isEmpty()
                ? EnumSet.noneOf(Event.class) : EnumSet.copyOf(events);
        this.bodySql = bodySql;
        this.timing = timing == null ? Timing.BEFORE : timing;
        this.priority = priority;
        this.granularity = granularity == null ? Granularity.ROW : granularity;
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

    public Timing getTiming() {
        return timing;
    }

    public int getPriority() {
        return priority;
    }

    public Granularity getGranularity() {
        return granularity;
    }

    public boolean firesOn(Event event) {
        return events.contains(event);
    }

    public boolean isAfter() {
        return timing == Timing.AFTER;
    }

    public boolean isStatementLevel() {
        return granularity == Granularity.STATEMENT;
    }

    public String describe() {
        StringBuilder text = new StringBuilder(timing.name());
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
        text.append(" ON ").append(tableName).append(" FOR EACH ").append(granularity.name());
        if (priority != 0) {
            text.append(" PRIORITY ").append(priority);
        }
        return text.append(" EXECUTE ").append(bodySql).toString();
    }
}
