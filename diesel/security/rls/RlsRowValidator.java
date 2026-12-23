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

    public record Check(String tableName, List<String> expressions, List<String> policyNames,
                        List<RowLevelSecurityPolicy.Kind> kinds) {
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

    private static final class PermissiveState {
        private boolean hasPermissive;
        private boolean matched;
        private String firstName;
        private String firstExpression;

        private void observe(boolean satisfied, String name, String expression) {
            if (!hasPermissive) {
                firstName = name;
                firstExpression = expression;
            }
            hasPermissive = true;
            matched |= satisfied;
        }
    }

    public static void validate(Table table, Map<String, Object> row) {
        Check check = ACTIVE.get();
        if (check == null || table == null
                || !table.getName().equalsIgnoreCase(check.tableName())) {
            return;
        }
        PermissiveState state = new PermissiveState();
        for (int i = 0; i < check.expressions().size(); i++) {
            validatePolicy(check, i, table, row, state);
        }
        if (state.hasPermissive && !state.matched) {
            throw denied(state.firstName, state.firstExpression, table.getName());
        }
    }

    private static void validatePolicy(Check check, int index, Table table,
                                       Map<String, Object> row, PermissiveState state) {
        String expression = check.expressions().get(index);
        String name = check.policyNames().get(index);
        boolean satisfied = ViewConditionEvaluator.satisfies(table, name, expression, row);
        RowLevelSecurityPolicy.Kind kind = index < check.kinds().size()
                ? check.kinds().get(index) : RowLevelSecurityPolicy.Kind.PERMISSIVE;
        if (kind == RowLevelSecurityPolicy.Kind.RESTRICTIVE) {
            if (!satisfied) {
                throw denied(name, expression, table.getName());
            }
        } else {
            state.observe(satisfied, name, expression);
        }
    }

    private static AccessDeniedException denied(String name, String expression, String table) {
        return new AccessDeniedException("Row-level security policy " + name
                + " rejected the row on table " + table + ": " + expression);
    }
}
