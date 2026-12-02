package diesel.constraint;

import diesel.Query;
import diesel.Table;

public final class ValidateConstraintQuery implements Query<Void> {
    private final String tableName;
    private final String constraintName;

    public ValidateConstraintQuery(String tableName, String constraintName) {
        this.tableName = tableName;
        this.constraintName = constraintName;
    }

    public String getTableName() {
        return tableName;
    }

    public String getConstraintName() {
        return constraintName;
    }

    @Override
    public Void execute(Table table) {
        return null;
    }
}
