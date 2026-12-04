package diesel;

import diesel.trigger.AfterTriggerExecutor;
import diesel.trigger.StatementTriggerExecutor;
import diesel.trigger.Trigger;
import diesel.trigger.TriggerExecutor;
import java.util.Map;
import java.util.function.BiFunction;

/**
 * Public bridge that lets the trigger package fire row-level BEFORE triggers
 * from package-private DML classes (mirrors {@code CascadeDmlBridge}).
 */
public final class TriggerDmlBridge {
    private TriggerDmlBridge() {
        throw new AssertionError("Utility class, do not instantiate");
    }

    public static void fireBeforeInsert(Table table, Map<String, Object> row) {
        Database database = table.getDatabase();
        if (database != null) {
            TriggerExecutor.fireInsert(database, table, row);
        }
    }

    public static Map<String, Object> fireBeforeUpdate(Table table, Map<String, Object> current,
                                                       Map<String, Object> prospective) {
        Database database = table.getDatabase();
        return database == null ? Map.of()
                : TriggerExecutor.fireUpdate(database, table, current, prospective);
    }

    public static void fireAfterInsert(Table table, Map<String, Object> row) {
        Database database = table.getDatabase();
        if (database != null) {
            AfterTriggerExecutor.fireInsert(database, table, row);
        }
    }

    public static void fireAfterUpdate(Table table, Map<String, Object> current,
                                       Map<String, Object> updated) {
        Database database = table.getDatabase();
        if (database != null) {
            AfterTriggerExecutor.fireUpdate(database, table, current, updated);
        }
    }

    public static void fireAfterDelete(Table table, Map<String, Object> oldRow) {
        Database database = table.getDatabase();
        if (database != null) {
            AfterTriggerExecutor.fireDelete(database, table, oldRow);
        }
    }

    public static void fireBeforeStatement(Table table, Trigger.Event event) {
        Database database = table.getDatabase();
        if (database != null) {
            StatementTriggerExecutor.fireBefore(database, table, event);
        }
    }

    public static void fireAfterStatement(Table table, Trigger.Event event, int affectedRows) {
        Database database = table.getDatabase();
        if (database != null) {
            StatementTriggerExecutor.fireAfter(database, table, event, affectedRows);
        }
    }

    public static Object coerceValue(Object value, String column, Class<?> expectedType) {
        return InsertQuery.convertValue(value, column, expectedType);
    }

    public static BiFunction<String, Class<?>, Object> defaultLiteralParser() {
        return QueryParser::parseDefaultLiteral;
    }

    public static String currentUser() {
        return CurrentUserContext.currentUser();
    }
}
