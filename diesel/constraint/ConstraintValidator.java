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
            if (child != null) {
                blocking = collectDeleteCascade(parent, parentRows, deleted, fk, child, cascades, blocking);
            }
        }
        if (blocking != null) {
            throw blocking;
        }
        CascadeExecutor.executeDelete(parent, deletedRowIndexes, cascades);
    }

    private ForeignKeyViolationException collectDeleteCascade(Table parent,
            List<Map<String, Object>> parentRows, Set<Integer> deleted, ForeignKeyConstraint fk,
            Table child, List<CascadeExecutor.DeleteTask> cascades,
            ForeignKeyViolationException blocking) {
        List<Object> values = new ArrayList<>(matchingDeletedValues(parent, parentRows, deleted, fk, child));
        if (values.isEmpty()) {
            return blocking;
        }
        if (isCascadeAction(fk.getOnDelete())) {
            cascades.add(new CascadeExecutor.DeleteTask(fk, child, values));
        } else if (blocking == null) {
            return violation(child, fk, values.get(0));
        }
        return blocking;
    }

    private Set<Object> matchingDeletedValues(Table parent, List<Map<String, Object>> parentRows,
                                              Set<Integer> deleted, ForeignKeyConstraint fk, Table child) {
        Set<Object> matchingValues = new LinkedHashSet<>();
        List<Map<String, Object>> childRows = child.getRows();
        for (int i = 0; i < childRows.size(); i++) {
            if (!child.isRowVisibleToReader(i) || (child == parent && deleted.contains(i))) {
                continue;
            }
            Object childValue = valueOf(childRows.get(i), fk.getChildColumn());
            if (childValue == null || !referencesDeletedRow(parent, deleted, fk, childValue)) {
                continue;
            }
            matchingValues.add(childValue);
        }
        return matchingValues;
    }

    private boolean referencesDeletedRow(Table parent, Set<Integer> deleted,
                                         ForeignKeyConstraint fk, Object childValue) {
        for (int parentIndex : parent.findRowsByValue(fk.getParentColumn(), childValue)) {
            if (deleted.contains(parentIndex)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isCascadeAction(ForeignKeyConstraint.ReferentialAction action) {
        return action == ForeignKeyConstraint.ReferentialAction.CASCADE
                || action == ForeignKeyConstraint.ReferentialAction.SET_NULL;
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
            processUpdateConstraint(parent, parentRows, updatedRowIndexes, updates, fk, cascades);
        }
        return cascades;
    }

    private void processUpdateConstraint(Table parent, List<Map<String, Object>> parentRows,
            List<Integer> updatedRowIndexes, Map<String, Object> updates, ForeignKeyConstraint fk,
            List<CascadeExecutor.UpdateTask> cascades) {
        Map<Integer, Object> oldKeys = collectOldKeys(parent, parentRows, updatedRowIndexes, fk);
        if (oldKeys.isEmpty()) {
            return;
        }
        Table child = resolver.apply(fk.getChildTable());
        if (child == null || (child == parent && containsKey(updates, fk.getChildColumn()))) {
            return;
        }
        Object newKey = valueOf(updates, fk.getParentColumn());
        Set<Object> matchingValues = matchingUpdatedValues(child, oldKeys, newKey, fk);
        if (matchingValues.isEmpty()) {
            return;
        }
        ForeignKeyConstraint.ReferentialAction action = fk.getOnUpdate();
        if (isCascadeAction(action)) {
            cascades.add(new CascadeExecutor.UpdateTask(fk, child, new ArrayList<>(matchingValues),
                    cascadeNewKey(action, newKey)));
        } else {
            throw violation(child, fk, matchingValues.iterator().next());
        }
    }

    private static Object cascadeNewKey(ForeignKeyConstraint.ReferentialAction action, Object newKey) {
        return action == ForeignKeyConstraint.ReferentialAction.SET_NULL ? null : newKey;
    }

    private static Map<Integer, Object> collectOldKeys(Table parent, List<Map<String, Object>> parentRows,
                                                       List<Integer> updatedRowIndexes, ForeignKeyConstraint fk) {
        Map<Integer, Object> oldKeys = new HashMap<>();
        for (int index : updatedRowIndexes) {
            if (index >= 0 && index < parentRows.size()) {
                oldKeys.put(index, valueOf(parent.getVisibleRowForReader(index, parentRows.get(index)),
                        fk.getParentColumn()));
            }
        }
        return oldKeys;
    }

    private Set<Object> matchingUpdatedValues(Table child, Map<Integer, Object> oldKeys,
                                              Object newKey, ForeignKeyConstraint fk) {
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
                if (oldKeyMatches(oldKey, childValue, newKey)) {
                    matchingValues.add(childValue);
                    break;
                }
            }
        }
        return matchingValues;
    }

    private static boolean oldKeyMatches(Object oldKey, Object childValue, Object newKey) {
        return oldKey != null && sameValue(oldKey, childValue) && !sameValue(childValue, newKey);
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
