package diesel.constraint;

/**
 * Marks a column that rejects NULL values on INSERT and UPDATE (prompt4 #92).
 */
public final class NotNullConstraint implements NamedConstraint {
    private final String name;
    private final String tableName;
    private final String column;

    public NotNullConstraint(String name, String tableName, String column) {
        this.name = ConstraintNames.normalize(name);
        this.tableName = tableName;
        this.column = column;
    }

    @Override
    public String getName() {
        return name;
    }

    public String getTableName() {
        return tableName;
    }

    public String getColumn() {
        return column;
    }

    @Override
    public String describe() {
        return "NOT NULL";
    }
}
