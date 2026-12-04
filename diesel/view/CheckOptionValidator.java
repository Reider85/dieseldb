package diesel.view;

import diesel.Table;
import java.util.Map;

public final class CheckOptionValidator {

    public record Check(String viewName, String baseTable, String where) {}

    private static final ThreadLocal<Check> ACTIVE = new ThreadLocal<>();

    private CheckOptionValidator() {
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
        if (check == null || table == null || !table.getName().equalsIgnoreCase(check.baseTable())) {
            return;
        }
        if (!diesel.ViewConditionEvaluator.satisfies(table, check.viewName(), check.where(), row)) {
            throw new CheckOptionViolationException("WITH CHECK OPTION violation on view " + check.viewName()
                    + ": row does not satisfy " + check.where());
        }
    }
}
