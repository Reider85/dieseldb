package diesel.security.rls;

import diesel.Table;
import diesel.ViewConditionEvaluator;
import diesel.security.AccessDeniedException;
import java.util.List;
import java.util.Map;

/**
 * Enforces INSERT policies: a policy's USING condition is evaluated against the
 * candidate row, because {@code INSERT ... VALUES} has no WHERE clause to which
 * a predicate could be added (prompt4 #119).
 */
public final class RlsRowValidator {

    public record Check(String tableName, List<String> expressions, List<String> policyNames) {
    }

    private static final ThreadLocal<Check> ACTIVE = new ThreadLocal<>();

    private RlsRowValidator() {
    }

    public static Check current() {
        return ACTIVE.get();
    }

    public static void arm(Check check) {
        if (check == null) {
            ACTIVE.remove();
        } else {
            ACTIVE.set(check);
        }
    }

    public static void validate(Table table, Map<String, Object> row) {
        Check check = ACTIVE.get();
        if (check == null || table == null
                || !table.getName().equalsIgnoreCase(check.tableName())) {
            return;
        }
        for (int i = 0; i < check.expressions().size(); i++) {
            String expression = check.expressions().get(i);
            String name = check.policyNames().get(i);
            if (!ViewConditionEvaluator.satisfies(table, name, expression, row)) {
                throw new AccessDeniedException("Row-level security policy " + name
                        + " rejected the row on table " + table.getName() + ": " + expression);
            }
        }
    }
}
