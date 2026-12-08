package diesel.security.rls;

import java.util.Locale;
import java.util.Map;

/**
 * One row-level security policy attached to a table and a SQL command
 * (prompt4 #119, R3-035 step 1/3).
 */
public final class RowLevelSecurityPolicy {

    public enum Command { SELECT, INSERT, UPDATE, DELETE }

    private final String name;
    private final String table;
    private final Command command;
    private final String expression;

    public RowLevelSecurityPolicy(String name, String table, Command command, String expression) {
        if (name == null || name.isBlank() || table == null || table.isBlank()
                || command == null || expression == null || expression.isBlank()) {
            throw new IllegalArgumentException("CREATE POLICY requires a name, table, command and USING condition");
        }
        this.name = name;
        this.table = table;
        this.command = command;
        this.expression = expression;
    }

    public String getName() {
        return name;
    }

    public String getTable() {
        return table;
    }

    public Command getCommand() {
        return command;
    }

    public String getExpression() {
        return expression;
    }

    public String key() {
        return key(table, command, name);
    }

    public static String key(String table, Command command, String name) {
        return upper(table) + '\u0000' + command + '\u0000' + upper(name);
    }

    public static String upper(String value) {
        return value == null ? "" : value.toUpperCase(Locale.ROOT);
    }

    public static Command parseCommand(String value) {
        if (value == null) {
            throw new IllegalArgumentException("Missing policy command");
        }
        try {
            return Command.valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid policy command: " + value
                    + " (expected SELECT, INSERT, UPDATE or DELETE)");
        }
    }

    public static RowLevelSecurityPolicy fromRow(Map<String, Object> row) {
        Object name = row.get(PolicyRegistry.POLICY_NAME_COLUMN);
        Object table = row.get(PolicyRegistry.TABLE_NAME_COLUMN);
        Object command = row.get(PolicyRegistry.COMMAND_COLUMN);
        Object expression = row.get(PolicyRegistry.EXPRESSION_COLUMN);
        if (!(name instanceof String n) || !(table instanceof String t)
                || !(command instanceof String c) || !(expression instanceof String e)) {
            return null;
        }
        return new RowLevelSecurityPolicy(n, t, parseCommand(c), e);
    }
}
