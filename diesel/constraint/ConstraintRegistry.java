package diesel.constraint;

import diesel.Table;
import java.util.ArrayList;
import java.util.List;

public final class ConstraintRegistry {
    private ConstraintRegistry() {
    }

    public static NamedConstraint find(Table table, String name) {
        if (table == null || name == null) {
            return null;
        }
        for (ForeignKeyConstraint fk : table.getForeignKeys()) {
            if (name.equalsIgnoreCase(fk.getName())) {
                return fk;
            }
        }
        for (CheckConstraint check : table.getCheckConstraints()) {
            if (name.equalsIgnoreCase(check.getName())) {
                return check;
            }
        }
        return null;
    }

    public static boolean remove(Table table, String name) {
        if (table == null || name == null) {
            return false;
        }
        if (table.removeForeignKey(name)) {
            return true;
        }
        return table.removeCheckConstraint(name);
    }

    public static void requireUniqueName(Table table, String name) {
        if (name == null) {
            return;
        }
        if (find(table, name) != null) {
            throw new IllegalArgumentException("Duplicate constraint name: " + name);
        }
    }

    public static List<NamedConstraint> all(Table table) {
        List<NamedConstraint> result = new ArrayList<>();
        if (table == null) {
            return result;
        }
        result.addAll(table.getForeignKeys());
        result.addAll(table.getCheckConstraints());
        return result;
    }
}
