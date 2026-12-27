package diesel.trigger;

import diesel.Database;
import diesel.Table;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Fires statement-level BEFORE/AFTER triggers once per DML statement
 * (prompt4 #99, R3-028). Bodies see statement metadata instead of rows.
 */
public final class StatementTriggerExecutor {
    private static final Pattern METADATA_TOKEN =
            Pattern.compile("\\b(AFFECTED_ROWS|TRIGGER_EVENT|TRIGGER_TABLE)\\b");

    private StatementTriggerExecutor() {
        throw new AssertionError("Utility class, do not instantiate");
    }

    public static void fireBefore(Database database, Table table, Trigger.Event event) {
        fire(database, table, event, Trigger.Timing.BEFORE, 0);
    }

    public static void fireAfter(Database database, Table table, Trigger.Event event, int affectedRows) {
        fire(database, table, event, Trigger.Timing.AFTER, affectedRows);
    }

    private static void fire(Database database, Table table, Trigger.Event event,
                             Trigger.Timing timing, int affectedRows) {
        if (database == null || TriggerExecutor.inBody()) {
            return;
        }
        List<Trigger> triggers = new ArrayList<>();
        for (Trigger trigger : database.getTriggerManager().forTable(table.getName())) {
            if (trigger.isStatementLevel() && trigger.getTiming() == timing
                    && trigger.firesOn(event)) {
                triggers.add(trigger);
            }
        }
        if (triggers.isEmpty()) {
            return;
        }
        triggers.sort(TriggerPriorityComparator.INSTANCE);
        for (Trigger trigger : triggers) {
            String body = bindMetadata(trigger.getBodySql(), event, table.getName(), affectedRows);
            TriggerExecutor.runInBody(() -> database.executeQuery(body, null));
        }
    }

    static String bindMetadata(String body, Trigger.Event event, String tableName, int affectedRows) {
        Matcher matcher = METADATA_TOKEN.matcher(body);
        StringBuffer rewritten = new StringBuffer();
        while (matcher.find()) {
            if (insideLiteral(body, matcher.start())) {
                continue;
            }
            String replacement = switch (matcher.group(1).toUpperCase(Locale.ROOT)) {
                case "AFFECTED_ROWS" -> Integer.toString(affectedRows);
                case "TRIGGER_EVENT" -> sqlLiteral(event.name());
                default -> sqlLiteral(tableName);
            };
            matcher.appendReplacement(rewritten, Matcher.quoteReplacement(replacement));
        }
        matcher.appendTail(rewritten);
        return rewritten.toString();
    }

    private static boolean insideLiteral(String sql, int position) {
        char delimiter = 0;
        int i = 0;
        while (i < position) {
            char current = sql.charAt(i);
            if (current == '\\' && i + 1 < position) {
                i++;
            } else if (delimiter == 0) {
                if (current == '\'' || current == '"') {
                    delimiter = current;
                }
            } else if (current == delimiter) {
                if (current == '\'' && i + 1 < position && sql.charAt(i + 1) == '\'') {
                    i++;
                } else {
                    delimiter = 0;
                }
            }
            i++;
        }
        return delimiter != 0;
    }

    private static String sqlLiteral(String value) {
        return "'" + value.replace("'", "''") + "'";
    }
}
