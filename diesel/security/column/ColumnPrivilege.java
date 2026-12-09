package diesel.security.column;

import diesel.security.Privilege;
import java.util.Collection;
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;

/**
 * A column-scoped privilege granted to a role (prompt4 #122, R3-036). A
 * table-wide grant is represented by an empty column set and covers every
 * column; a column-scoped grant covers only the listed columns.
 */
public final class ColumnPrivilege {

    private final Privilege.Action action;
    private final String tableName;
    private final Set<String> columns;

    public ColumnPrivilege(Privilege.Action action, String tableName, Collection<String> columns) {
        if (action == null) {
            throw new IllegalArgumentException("Action must not be null");
        }
        this.action = action;
        this.tableName = tableName == null ? "" : tableName;
        Set<String> normalized = new TreeSet<>();
        if (columns != null) {
            for (String column : columns) {
                if (column != null && !column.isBlank()) {
                    normalized.add(normalize(column));
                }
            }
        }
        this.columns = Set.copyOf(normalized);
    }

    public Privilege.Action getAction() {
        return action;
    }

    public String getTableName() {
        return tableName;
    }

    /** Uppercase column names, empty for a table-wide grant. */
    public Set<String> getColumns() {
        return columns;
    }

    public boolean isTableWide() {
        return columns.isEmpty();
    }

    public boolean matches(Privilege.Action candidateAction, String candidateTable, String column) {
        if (action != candidateAction || !normalize(tableName).equals(normalize(candidateTable))) {
            return false;
        }
        return columns.isEmpty() || columns.contains(normalize(column));
    }

    /** Storage encoding: uppercase, comma-separated identifiers. */
    public String encodedColumns() {
        return String.join(",", columns);
    }

    public static Set<String> decodeColumns(Object encoded) {
        Set<String> decoded = new TreeSet<>();
        if (encoded == null) {
            return decoded;
        }
        String text = String.valueOf(encoded).trim();
        if (text.isEmpty() || "NULL".equalsIgnoreCase(text)) {
            return decoded;
        }
        for (String column : text.split("\\s*,\\s*")) {
            if (!column.isBlank()) {
                decoded.add(normalize(column));
            }
        }
        return decoded;
    }

    private static String normalize(String value) {
        return value == null ? "" : value.toUpperCase(Locale.ROOT);
    }

    @Override
    public String toString() {
        return "ColumnPrivilege{action=" + action + ", table='" + tableName + "', columns=" + columns + '}';
    }
}
