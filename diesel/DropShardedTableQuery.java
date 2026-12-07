package diesel;

public final class DropShardedTableQuery implements Query<Void> {
    private final String tableName;

    public DropShardedTableQuery(String tableName) {
        this.tableName = tableName;
    }

    public String getTableName() {
        return tableName;
    }

    @Override
    public Void execute(Table table) {
        throw new UnsupportedOperationException("DROP SHARDED TABLE requires database context");
    }

    @Override
    public Void execute(Database database, long txid) {
        database.dropShardedTable(tableName);
        return null;
    }

    @Override
    public Table extractTableForQuery(Database database, long txid) {
        return null;
    }
}
