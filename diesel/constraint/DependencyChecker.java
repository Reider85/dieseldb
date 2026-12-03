package diesel.constraint;

import diesel.Database;
import diesel.Table;
import java.util.ArrayList;
import java.util.List;

/**
 * Resolves object dependencies for {@code DROP CONSTRAINT [CASCADE]} (prompt4 #93).
 * In this engine a foreign key depends on the unique key it references; named
 * UNIQUE constraints are addressable through CREATE UNIQUE INDEX &lt;name&gt;.
 * CHECK, NOT NULL, DEFAULT and FK constraints have no dependents of their own.
 */
public final class DependencyChecker {
    private DependencyChecker() {
    }

    public record Dependent(Table child, ForeignKeyConstraint constraint) {
    }

    public static List<Dependent> findDependents(Database database, Table table,
                                                 NamedConstraint target) {
        if (!(target instanceof UniqueConstraint unique)) {
            return List.of();
        }
        String parentTable = table.getName();
        String parentColumn = unique.getColumn();
        List<Dependent> result = new ArrayList<>();
        for (ForeignKeyConstraint fk : database.getForeignKeysReferencing(parentTable)) {
            if (parentColumn.equalsIgnoreCase(fk.getParentColumn())) {
                Table child = database.getTable(fk.getChildTable());
                if (child != null) {
                    result.add(new Dependent(child, fk));
                }
            }
        }
        return result;
    }

    public static String describe(List<Dependent> dependents) {
        List<String> names = new ArrayList<>();
        for (Dependent dependent : dependents) {
            names.add(dependent.constraint().getName() + " on " + dependent.child().getName());
        }
        return String.join(", ", names);
    }
}
