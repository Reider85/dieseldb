package diesel.constraint;

import diesel.Database;
import diesel.Table;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

public final class ConstraintValidator {
    private final Function<String, Table> resolver;

    public ConstraintValidator(Function<String, Table> resolver) {
        this.resolver = resolver;
    }

    public static ConstraintValidator forTable(Table table) {
        return new ConstraintValidator(Database.currentTableResolver(table));
    }

    public void checkChildRow(Table child, Map<String, Object> row, Map<String, Object> oldRow) {
        for (ForeignKeyConstraint fk : child.getForeignKeys()) {
            Object value = valueOf(row, fk.getChildColumn());
            if (value == null) {
                continue;
            }
            if (oldRow != null && sameValue(valueOf(oldRow, fk.getChildColumn()), value)) {
                continue;
            }
            Table parent = resolveParent(fk);
            List<Integer> hits = parent.findRowsByValue(fk.getParentColumn(), value);
            if (hits.isEmpty()) {
                throw violation(child, fk, value);
            }
        }
    }

    public void checkAllChildRows(Table child) {
        List<Map<String, Object>> rows = child.getRows();
        for (int i = 0; i < rows.size(); i++) {
            if (child.isRowVisibleToReader(i)) {
                checkChildRow(child, rows.get(i), null);
            }
        }
    }

    public void checkParentDelete(Table parent, List<Integer> deletedRowIndexes) {
        Database database = parent.getDatabase();
        if (database == null || deletedRowIndexes.isEmpty()) {
            return;
        }
        Set<Integer> deleted = new HashSet<>(deletedRowIndexes);
        List<Map<String, Object>> parentRows = parent.getRows();
        for (ForeignKeyConstraint fk : database.getForeignKeysReferencing(parent.getName())) {
            Table child = resolver.apply(fk.getChildTable());
            if (child == null) {
                continue;
            }
            List<Map<String, Object>> childRows = child.getRows();
            for (int i = 0; i < childRows.size(); i++) {
                if (!child.isRowVisibleToReader(i) || (child == parent && deleted.contains(i))) {
                    continue;
                }
                Object childValue = valueOf(childRows.get(i), fk.getChildColumn());
                if (childValue == null) {
                    continue;
                }
                for (int parentIndex : parent.findRowsByValue(fk.getParentColumn(), childValue)) {
                    if (deleted.contains(parentIndex)) {
                        throw violation(child, fk, childValue);
                    }
                }
            }
        }
    }

    public void checkParentUpdate(Table parent, List<Integer> updatedRowIndexes, Map<String, Object> updates) {
        Database database = parent.getDatabase();
        if (database == null || updatedRowIndexes.isEmpty() || updates == null || updates.isEmpty()) {
            return;
        }
        List<Map<String, Object>> parentRows = parent.getRows();
        for (ForeignKeyConstraint fk : database.getForeignKeysReferencing(parent.getName())) {
            if (!containsKey(updates, fk.getParentColumn())) {
                continue;
            }
            Map<Integer, Object> oldKeys = new HashMap<>();
            for (int index : updatedRowIndexes) {
                if (index >= 0 && index < parentRows.size()) {
                    oldKeys.put(index, valueOf(parent.getVisibleRowForReader(index, parentRows.get(index)),
                            fk.getParentColumn()));
                }
            }
            if (oldKeys.isEmpty()) {
                continue;
            }
            Table child = resolver.apply(fk.getChildTable());
            if (child == null) {
                continue;
            }
            boolean childKeyAlsoUpdated = child == parent && containsKey(updates, fk.getChildColumn());
            if (childKeyAlsoUpdated) {
                continue;
            }
            Object newKey = valueOf(updates, fk.getParentColumn());
            List<Map<String, Object>> childRows = child.getRows();
            for (int i = 0; i < childRows.size(); i++) {
                if (!child.isRowVisibleToReader(i)) {
                    continue;
                }
                Object childValue = valueOf(childRows.get(i), fk.getChildColumn());
                if (childValue == null) {
                    continue;
                }
                for (Object oldKey : oldKeys.values()) {
                    if (oldKey != null && sameValue(oldKey, childValue) && !sameValue(childValue, newKey)) {
                        throw violation(child, fk, childValue);
                    }
                }
            }
        }
    }

    private Table resolveParent(ForeignKeyConstraint fk) {
        Table parent = resolver.apply(fk.getParentTable());
        if (parent == null) {
            throw new ForeignKeyViolationException("Parent table not found for foreign key: "
                    + fk.getParentTable() + " (referenced by " + fk.describe() + ")");
        }
        return parent;
    }

    private static ForeignKeyViolationException violation(Table child, ForeignKeyConstraint fk, Object value) {
        return new ForeignKeyViolationException("Foreign key violation in table " + child.getName()
                + ": " + fk.describe() + " has no matching parent for value '" + value + "'");
    }

    private static Object valueOf(Map<String, Object> row, String column) {
        if (row == null || column == null) {
            return null;
        }
        Object direct = row.get(column);
        if (direct != null || row.containsKey(column)) {
            return direct;
        }
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(column)) {
                return entry.getValue();
            }
        }
        return null;
    }

    private static boolean containsKey(Map<String, Object> row, String column) {
        if (row == null) {
            return false;
        }
        if (row.containsKey(column)) {
            return true;
        }
        for (String key : row.keySet()) {
            if (key.equalsIgnoreCase(column)) {
                return true;
            }
        }
        return false;
    }

    private static boolean sameValue(Object left, Object right) {
        if (left == null || right == null) {
            return left == right;
        }
        if (left instanceof Number && right instanceof Number) {
            try {
                return new BigDecimal(left.toString()).compareTo(new BigDecimal(right.toString())) == 0;
            } catch (NumberFormatException e) {
                return Objects.equals(left, right);
            }
        }
        return Objects.equals(left, right);
    }

}
