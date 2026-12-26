package diesel.constraint;

import diesel.Query;
import diesel.Table;

public record ValidateConstraintQuery(String tableName, String constraintName) implements Query<Void> {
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
