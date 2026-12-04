package diesel.trigger;

import diesel.Database;
import diesel.Table;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Fires row-level AFTER triggers for their side effects (prompt4 #98, R3-028). */
public final class AfterTriggerExecutor {
    private static final Pattern REFERENCE =
            Pattern.compile("(?i)\\b(OLD|NEW)\\.([A-Za-z_][A-Za-z0-9_]*)");

    private AfterTriggerExecutor() {
        throw new AssertionError("Utility class, do not instantiate");
    }

    public static void fireInsert(Database database, Table table, Map<String, Object> newRow) {
        fire(database, table, Trigger.Event.INSERT, null, newRow);
    }

    public static void fireUpdate(Database database, Table table,
                                  Map<String, Object> oldRow, Map<String, Object> newRow) {
        fire(database, table, Trigger.Event.UPDATE, oldRow, newRow);
    }

    public static void fireDelete(Database database, Table table, Map<String, Object> oldRow) {
        fire(database, table, Trigger.Event.DELETE, oldRow, Map.of());
    }

    private static void fire(Database database, Table table, Trigger.Event event,
                             Map<String, Object> oldRow, Map<String, Object> newRow) {
        if (database == null || TriggerExecutor.inBody()) {
            return;
        }
        List<Trigger> triggers = new ArrayList<>();
        for (Trigger trigger : database.getTriggerManager().forTable(table.getName())) {
            if (trigger.getTiming() == Trigger.Timing.AFTER && !trigger.isStatementLevel()
                    && trigger.firesOn(event)) {
                triggers.add(trigger);
            }
        }
        if (triggers.isEmpty()) {
            return;
        }
        triggers.sort(TriggerPriorityComparator.INSTANCE);
        Map<String, Class<?>> columnTypes = table.getColumnTypes();
        for (Trigger trigger : triggers) {
            String body = bindReferences(trigger, event, columnTypes, oldRow, newRow);
            TriggerExecutor.runInBody(() -> database.executeQuery(body, null));
        }
    }

    private static String bindReferences(Trigger trigger, Trigger.Event event,
                                         Map<String, Class<?>> columnTypes,
                                         Map<String, Object> oldRow, Map<String, Object> newRow) {
        Matcher matcher = REFERENCE.matcher(trigger.getBodySql());
        StringBuffer rewritten = new StringBuffer();
        while (matcher.find()) {
            boolean old = matcher.group(1).equalsIgnoreCase("OLD");
            Map<String, Object> row = old ? oldRow : newRow;
            if (row == null) {
                throw new IllegalArgumentException((old ? "OLD" : "NEW")
                        + " row is not available in AFTER " + event + " trigger " + trigger.getName());
            }
            String column = resolveColumn(columnTypes, matcher.group(2));
            matcher.appendReplacement(rewritten, Matcher.quoteReplacement(sqlLiteral(lookup(row, column))));
        }
        matcher.appendTail(rewritten);
        return rewritten.toString();
    }

    private static String resolveColumn(Map<String, Class<?>> columnTypes, String name) {
        for (String column : columnTypes.keySet()) {
            if (column.equalsIgnoreCase(name)) {
                return column;
            }
        }
        throw new IllegalArgumentException("Unknown column in trigger body: " + name);
    }

    private static Object lookup(Map<String, Object> row, String column) {
        if (row.containsKey(column)) {
            return row.get(column);
        }
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(column)) {
                return entry.getValue();
            }
        }
        return null;
    }

    private static String sqlLiteral(Object value) {
        if (value == null) {
            return "NULL";
        }
        if (value instanceof String text) {
            return "'" + text.replace("'", "''") + "'";
        }
        if (value instanceof Boolean) {
            return value.toString().toUpperCase(Locale.ROOT);
        }
        if (value instanceof LocalDate || value instanceof LocalDateTime) {
            return "'" + value + "'";
        }
        return value.toString();
    }
}
