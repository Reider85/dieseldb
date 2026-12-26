package diesel.constraint;

/**
 * Marks a column that rejects NULL values on INSERT and UPDATE (prompt4 #92).
 */
public record NotNullConstraint(String name, String tableName, String column) implements NamedConstraint {
    public NotNullConstraint {
        name = ConstraintNames.normalize(name);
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
