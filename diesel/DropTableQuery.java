package diesel;

/**
 * Executes a DROP TABLE statement: drops the table through the database.
 *
 * @see Query
 */
class DropTableQuery implements Query<Void> {
    private final String tableName;
    private final boolean cascade;

    public DropTableQuery(String tableName) {
        this(tableName, false);
    }

    public DropTableQuery(String tableName, boolean cascade) {
        this.tableName = tableName;
        this.cascade = cascade;
    }

    public String getTableName() {
        return tableName;
    }

    public boolean isCascade() {
        return cascade;
    }

    @Override
    public Void execute(Table table) {
        table.getDatabase().dropTable(tableName, cascade);
        return null;
    }
}
