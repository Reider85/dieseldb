package diesel.constraint;

import diesel.Table;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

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
        for (Map.Entry<String, String> unique : table.getNamedUniqueConstraints().entrySet()) {
            if (name.equalsIgnoreCase(unique.getKey())) {
                return new UniqueConstraint(unique.getKey(), table.getName(), unique.getValue());
            }
        }
        for (NotNullConstraint notNull : table.getNotNullConstraints()) {
            if (name.equalsIgnoreCase(notNull.getName())) {
                return notNull;
            }
        }
        for (DefaultExpression defaults : table.getDefaultConstraints()) {
            if (name.equalsIgnoreCase(defaults.getName())) {
                return defaults;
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
        if (table.removeCheckConstraint(name)) {
            return true;
        }
        if (table.removeUniqueConstraint(name)) {
            return true;
        }
        if (table.removeNotNullConstraint(name)) {
            return true;
        }
        return table.removeDefaultConstraint(name);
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
        for (Map.Entry<String, String> unique : table.getNamedUniqueConstraints().entrySet()) {
            result.add(new UniqueConstraint(unique.getKey(), table.getName(), unique.getValue()));
        }
        result.addAll(table.getNotNullConstraints());
        result.addAll(table.getDefaultConstraints());
        return result;
    }
}
