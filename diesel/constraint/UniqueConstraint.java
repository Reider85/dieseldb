package diesel.constraint;

/** Named UNIQUE constraint backed by a secondary index (prompt4 #93). */
public record UniqueConstraint(String name, String tableName, String column) implements NamedConstraint {
    public UniqueConstraint {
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
        return "UNIQUE (" + column + ")";
    }
}
