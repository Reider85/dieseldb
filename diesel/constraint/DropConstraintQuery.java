package diesel.constraint;

import diesel.Query;
import diesel.Table;

public final class DropConstraintQuery implements Query<Void> {
    private final String tableName;
    private final String constraintName;
    private final boolean cascade;

    public DropConstraintQuery(String tableName, String constraintName) {
        this(tableName, constraintName, false);
    }

    public DropConstraintQuery(String tableName, String constraintName, boolean cascade) {
        this.tableName = tableName;
        this.constraintName = constraintName;
        this.cascade = cascade;
    }

    public String getTableName() {
        return tableName;
    }

    public String getConstraintName() {
        return constraintName;
    }

    public boolean isCascade() {
        return cascade;
    }

    @Override
    public Void execute(Table table) {
        return null;
    }
}
