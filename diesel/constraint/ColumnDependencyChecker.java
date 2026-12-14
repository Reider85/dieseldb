package diesel.constraint;

import diesel.Database;
import diesel.Table;
import diesel.view.ViewDefinition;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Resolves objects that reference a specific column for {@code ALTER TABLE ... DROP COLUMN}
 * (prompt4 #149). Without CASCADE such dependencies block the drop; with CASCADE they are
 * removed together with the column.
 */
public final class ColumnDependencyChecker {
    private ColumnDependencyChecker() {
    }

    public enum Kind {
        CHECK, FOREIGN_KEY, VIEW
    }

    public record ColumnDependent(Kind kind, String name, String ownerTable) {
    }

    private static final Pattern STRING_LITERAL = Pattern.compile("'(?:''|[^'])*'");

    public static List<ColumnDependent> findDependents(Database database, Table table,
                                                       String column,
                                                       Collection<ViewDefinition> views) {
        List<ColumnDependent> result = new ArrayList<>();
        for (CheckConstraint check : table.getCheckConstraints()) {
            if (referencesColumn(check.getExpression(), column)) {
                result.add(new ColumnDependent(Kind.CHECK, check.getName(), table.getName()));
            }
        }
        for (ForeignKeyConstraint fk : table.getForeignKeys()) {
            if (column.equalsIgnoreCase(fk.getChildColumn())
                    || column.equalsIgnoreCase(fk.getParentColumn())) {
                result.add(new ColumnDependent(Kind.FOREIGN_KEY, fk.getName(), table.getName()));
            }
        }
        for (ForeignKeyConstraint fk : database.getForeignKeysReferencing(table.getName())) {
            if (column.equalsIgnoreCase(fk.getParentColumn())) {
                String owner = fk.getChildTable();
                if (owner == null || owner.equalsIgnoreCase(table.getName())) {
                    continue;
                }
                result.add(new ColumnDependent(Kind.FOREIGN_KEY, fk.getName(), owner));
            }
        }
        if (views != null) {
            for (ViewDefinition view : views) {
                if (view.getSourceTables().contains(columnKey(table.getName()))
                        && referencesColumn(view.getSelectSql(), column)) {
                    result.add(new ColumnDependent(Kind.VIEW, view.getViewName(), null));
                }
            }
        }
        return result;
    }

    public static String describe(List<ColumnDependent> dependents) {
        List<String> names = new ArrayList<>();
        for (ColumnDependent dependent : dependents) {
            String label = switch (dependent.kind()) {
                case CHECK -> "CHECK " + dependent.name();
                case FOREIGN_KEY -> "foreign key " + dependent.name();
                case VIEW -> "view " + dependent.name();
            };
            names.add(dependent.ownerTable() == null ? label : label + " on " + dependent.ownerTable());
        }
        return String.join(", ", names);
    }

    private static boolean referencesColumn(String sql, String column) {
        if (sql == null || column == null || column.isBlank()) {
            return false;
        }
        String withoutLiterals = STRING_LITERAL.matcher(sql).replaceAll(" ");
        return Pattern.compile("(?i)\\b" + Pattern.quote(column) + "\\b")
                .matcher(withoutLiterals).find();
    }

    private static String columnKey(String value) {
        return value == null ? "" : value.trim().toUpperCase(Locale.ROOT);
    }
}
