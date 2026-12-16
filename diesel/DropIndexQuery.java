package diesel;

/**
 * Parsed {@code DROP INDEX <name> [ON <table>]} statement (prompt4 #150).
 * The table is optional: when omitted, the engine looks the index up across
 * every registered table.
 */
public final class DropIndexQuery implements Query<Void> {

    private final String indexName;
    private final String tableName;
    private final boolean ifExists;

    public DropIndexQuery(String indexName) {
        this(indexName, null, false);
    }

    public DropIndexQuery(String indexName, String tableName) {
        this(indexName, tableName, false);
    }

    public DropIndexQuery(String indexName, String tableName, boolean ifExists) {
        this.indexName = indexName;
        this.tableName = tableName;
        this.ifExists = ifExists;
    }

    public String getIndexName() {
        return indexName;
    }

    public String getTableName() {
        return tableName;
    }

    public boolean isIfExists() {
        return ifExists;
    }

    @Override
    public Void execute(Table table) {
        throw new UnsupportedOperationException("DROP INDEX requires a Database context");
    }

    @Override
    public Void execute(Database database, long txid) {
        database.dropIndex(this, null);
        return null;
    }
}
