package diesel;

public record DropShardedTableQuery(String tableName) implements Query<Void> {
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
