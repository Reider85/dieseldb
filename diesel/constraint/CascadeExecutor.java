package diesel.constraint;

import diesel.CascadeDmlBridge;
import diesel.Table;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Executes referential cascade actions discovered by {@link ConstraintValidator}.
 *
 * <p>Recursion is bounded two ways: an active set of {@code (table, row index)}
 * keys catches cycles (including self-references), and a depth cap catches
 * runaway chains. Both produce a {@link ForeignKeyViolationException} instead of
 * overflowing the stack.
 */
public final class CascadeExecutor {
    private static final int DEFAULT_MAX_DEPTH = 100;
    private static final String MAX_DEPTH_PROPERTY = "diesel.fk.cascade.max.depth";

    private CascadeExecutor() {
        throw new AssertionError("Utility class, do not instantiate");
    }

    public record DeleteTask(ForeignKeyConstraint fk, Table child, List<Object> keyValues) {}

    public record UpdateTask(ForeignKeyConstraint fk, Table child, List<Object> oldKeys, Object newKey) {}

    private static final class Guard {
        final Set<String> activeKeys = new HashSet<>();
        int depth;
    }

    private static final ThreadLocal<Guard> ACTIVE = new ThreadLocal<>();

    public static void executeDelete(Table parent, List<Integer> deletedRows, List<DeleteTask> tasks) {
        if (tasks.isEmpty()) {
            return;
        }
        Guard guard = ACTIVE.get();
        boolean created = guard == null;
        if (created) {
            guard = new Guard();
            ACTIVE.set(guard);
        }
        try {
            enter(guard, parent, deletedRows);
            for (DeleteTask task : tasks) {
                List<Object> values = distinct(task.keyValues());
                if (values.isEmpty()) {
                    continue;
                }
                ForeignKeyConstraint.ReferentialAction action = task.fk().getOnDelete();
                if (action == ForeignKeyConstraint.ReferentialAction.CASCADE) {
                    CascadeDmlBridge.deleteRows(task.child(), task.fk().getChildColumn(), values);
                } else if (action == ForeignKeyConstraint.ReferentialAction.SET_NULL) {
                    CascadeDmlBridge.updateRows(task.child(), task.fk().getChildColumn(), null, values);
                }
                CascadeDmlBridge.afterCascade(task.child(), task.child().getName());
            }
        } finally {
            leave(guard, parent, deletedRows);
            if (created) {
                ACTIVE.remove();
            }
        }
    }

    public static void executeUpdate(Table parent, List<Integer> updatedRows, List<UpdateTask> tasks) {
        if (tasks.isEmpty()) {
            return;
        }
        Guard guard = ACTIVE.get();
        boolean created = guard == null;
        if (created) {
            guard = new Guard();
            ACTIVE.set(guard);
        }
        try {
            enter(guard, parent, updatedRows);
            for (UpdateTask task : tasks) {
                List<Object> values = distinct(task.oldKeys());
                if (values.isEmpty()) {
                    continue;
                }
                CascadeDmlBridge.updateRows(task.child(), task.fk().getChildColumn(), task.newKey(), values);
                CascadeDmlBridge.afterCascade(task.child(), task.child().getName());
            }
        } finally {
            leave(guard, parent, updatedRows);
            if (created) {
                ACTIVE.remove();
            }
        }
    }

    private static void enter(Guard guard, Table table, List<Integer> rows) {
        int nextDepth = guard.depth + 1;
        if (nextDepth > maxDepth()) {
            throw new ForeignKeyViolationException(
                    "Cascade depth limit " + maxDepth() + " exceeded at table " + table.getName());
        }
        List<String> keys = new ArrayList<>(rows.size());
        for (int index : rows) {
            String key = key(table, index);
            if (guard.activeKeys.contains(key)) {
                throw new ForeignKeyViolationException(
                        "Cascade cycle detected at " + table.getName() + " row " + index);
            }
            keys.add(key);
        }
        guard.activeKeys.addAll(keys);
        guard.depth = nextDepth;
    }

    private static void leave(Guard guard, Table table, List<Integer> rows) {
        for (int index : rows) {
            guard.activeKeys.remove(key(table, index));
        }
        guard.depth--;
    }

    private static String key(Table table, int rowIndex) {
        return table.getName() + "#" + rowIndex;
    }

    private static List<Object> distinct(List<Object> values) {
        LinkedHashSet<Object> unique = new LinkedHashSet<>();
        if (values != null) {
            for (Object value : values) {
                if (value != null) {
                    unique.add(value);
                }
            }
        }
        return new ArrayList<>(unique);
    }

    private static int maxDepth() {
        String configured = System.getProperty(MAX_DEPTH_PROPERTY);
        if (configured != null) {
            try {
                int value = Integer.parseInt(configured.trim());
                if (value > 0) {
                    return value;
                }
            } catch (NumberFormatException ignored) {
                // Fall through to the default.
            }
        }
        return DEFAULT_MAX_DEPTH;
    }
}
