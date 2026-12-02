package diesel;

import diesel.constraint.NotNullViolationException;

import java.util.Map;

/** Enforces column-level NOT NULL metadata on rows before they are stored. */
final class NotNullEvaluator {
    private NotNullEvaluator() {
    }

    static void validateRow(Table table, Map<String, Object> row) {
        for (String column : table.getNotNullColumns()) {
            if (!row.containsKey(column)) {
                if (hasSequence(table, column)) {
                    continue;
                }
                throw violation(table, column);
            }
            if (row.get(column) == null) {
                throw violation(table, column);
            }
        }
    }

    private static boolean hasSequence(Table table, String column) {
        for (String name : table.getSequences().keySet()) {
            if (name.equalsIgnoreCase(column)) {
                return true;
            }
        }
        return false;
    }

    private static NotNullViolationException violation(Table table, String column) {
        return new NotNullViolationException("NOT NULL constraint violation on table "
                + table.getName() + ": column " + column + " cannot be null");
    }
}
