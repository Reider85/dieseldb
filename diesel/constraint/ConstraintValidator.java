package diesel.constraint;

import diesel.Database;
import diesel.Table;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.function.BooleanSupplier;
import java.util.function.LongConsumer;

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
            if (!fk.isValidated()) {
                continue;
            }
            checkChildRowAgainst(child, fk, row, oldRow);
        }
    }

    private void checkChildRowAgainst(Table child, ForeignKeyConstraint fk, Map<String, Object> row,
                                      Map<String, Object> oldRow) {
        Object value = valueOf(row, fk.getChildColumn());
        if (value == null) {
            return;
        }
        if (oldRow != null && sameValue(valueOf(oldRow, fk.getChildColumn()), value)) {
            return;
        }
        Table parent = resolveParent(fk);
        List<Integer> hits = parent.findRowsByValue(fk.getParentColumn(), value);
        if (hits.isEmpty()) {
            throw violation(child, fk, value);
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

    public void validateExistingRows(Table child, ForeignKeyConstraint constraint, LongConsumer progress,
                                     BooleanSupplier cancelled) {
        List<Map<String, Object>> rows = child.getRows();
        for (int i = 0; i < rows.size(); i++) {
            if (cancelled != null && cancelled.getAsBoolean()) {
                throw new IllegalStateException("Constraint validation interrupted");
            }
            if (child.isRowVisibleToReader(i)) {
                checkChildRowAgainst(child, constraint, rows.get(i), null);
            }
            if (progress != null && ((i & 511) == 511 || i == rows.size() - 1)) {
                progress.accept((long) i + 1);
            }
            if ((i & 1023) == 1023) {
                Thread.yield();
            }
        }
        if (progress != null && rows.isEmpty()) {
            progress.accept(0L);
        }
    }

    public void checkParentDelete(Table parent, List<Integer> deletedRowIndexes) {
        Database database = parent.getDatabase();
        if (database == null || deletedRowIndexes.isEmpty()) {
            return;
        }
        Set<Integer> deleted = new HashSet<>(deletedRowIndexes);
        List<Map<String, Object>> parentRows = parent.getRows();
        ForeignKeyViolationException blocking = null;
        List<CascadeExecutor.DeleteTask> cascades = new ArrayList<>();
        for (ForeignKeyConstraint fk : database.getForeignKeysReferencing(parent.getName())) {
            if (!fk.isValidated()) {
                continue;
            }
            Table child = resolver.apply(fk.getChildTable());
            if (child == null) {
                continue;
            }
            Set<Object> matchingValues = new LinkedHashSet<>();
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
                        matchingValues.add(childValue);
                        break;
                    }
                }
            }
            if (matchingValues.isEmpty()) {
                continue;
            }
            List<Object> values = new ArrayList<>(matchingValues);
            ForeignKeyConstraint.ReferentialAction action = fk.getOnDelete();
            if (action == ForeignKeyConstraint.ReferentialAction.CASCADE
                    || action == ForeignKeyConstraint.ReferentialAction.SET_NULL) {
                cascades.add(new CascadeExecutor.DeleteTask(fk, child, values));
            } else if (blocking == null) {
                blocking = violation(child, fk, values.get(0));
            }
        }
        if (blocking != null) {
            throw blocking;
        }
        CascadeExecutor.executeDelete(parent, deletedRowIndexes, cascades);
    }

    /**
     * Returns the cascades that must run after the parent rows were updated.
     * NO ACTION/RESTRICT violations are thrown immediately; CASCADE/SET NULL
     * are deferred because the child-side existence check would otherwise see
     * a parent key that has not been written yet.
     */
    public List<CascadeExecutor.UpdateTask> checkParentUpdate(Table parent, List<Integer> updatedRowIndexes,
                                                              Map<String, Object> updates) {
        List<CascadeExecutor.UpdateTask> cascades = new ArrayList<>();
        Database database = parent.getDatabase();
        if (database == null || updatedRowIndexes.isEmpty() || updates == null || updates.isEmpty()) {
            return cascades;
        }
        List<Map<String, Object>> parentRows = parent.getRows();
        for (ForeignKeyConstraint fk : database.getForeignKeysReferencing(parent.getName())) {
            if (!fk.isValidated() || !containsKey(updates, fk.getParentColumn())) {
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
            Set<Object> matchingValues = new LinkedHashSet<>();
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
                        matchingValues.add(childValue);
                        break;
                    }
                }
            }
            if (matchingValues.isEmpty()) {
                continue;
            }
            ForeignKeyConstraint.ReferentialAction action = fk.getOnUpdate();
            if (action == ForeignKeyConstraint.ReferentialAction.CASCADE
                    || action == ForeignKeyConstraint.ReferentialAction.SET_NULL) {
                Object cascadeNewKey = action == ForeignKeyConstraint.ReferentialAction.SET_NULL ? null : newKey;
                cascades.add(new CascadeExecutor.UpdateTask(fk, child, new ArrayList<>(matchingValues), cascadeNewKey));
            } else {
                throw violation(child, fk, matchingValues.iterator().next());
            }
        }
        return cascades;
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
