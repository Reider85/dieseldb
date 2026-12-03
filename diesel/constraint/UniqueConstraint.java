package diesel.constraint;

/** Named UNIQUE constraint backed by a secondary index (prompt4 #93). */
public final class UniqueConstraint implements NamedConstraint {
    private final String name;
    private final String tableName;
    private final String column;

    public UniqueConstraint(String name, String tableName, String column) {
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
        return "UNIQUE (" + column + ")";
    }
}
