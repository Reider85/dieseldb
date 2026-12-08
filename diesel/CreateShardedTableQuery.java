package diesel;

import java.util.Map;

public final class CreateShardedTableQuery implements Query<Void> {
    private final CreateTableQuery base;
    private final String shardKey;
    private final int shardCount;
    private final String columnsSql;
    private final String nodeSpec;
    private final boolean broadcast;

    public CreateShardedTableQuery(CreateTableQuery base, String shardKey, int shardCount,
                                   String columnsSql, String nodeSpec) {
        this(base, shardKey, shardCount, columnsSql, nodeSpec, false);
    }

    public CreateShardedTableQuery(CreateTableQuery base, String shardKey, int shardCount,
                                   String columnsSql, String nodeSpec, boolean broadcast) {
        this.base = base;
        this.shardKey = shardKey;
        this.shardCount = shardCount;
        this.columnsSql = columnsSql;
        this.nodeSpec = nodeSpec;
        this.broadcast = broadcast;
    }

    public CreateTableQuery getBase() {
        return base;
    }

    public String getTableName() {
        return base.getTableName();
    }

    public String getShardKey() {
        return shardKey;
    }

    public int getShardCount() {
        return shardCount;
    }

    public String getColumnsSql() {
        return columnsSql;
    }

    public String getNodeSpec() {
        return nodeSpec;
    }

    public boolean isBroadcast() {
        return broadcast;
    }

    public Map<String, Class<?>> getColumnTypes() {
        return base.getColumnTypes();
    }

    @Override
    public Void execute(Table table) {
        throw new UnsupportedOperationException("CREATE SHARDED TABLE requires database context");
    }

    @Override
    public Void execute(Database database, long txid) {
        database.createShardedTable(this);
        return null;
    }

    @Override
    public Table extractTableForQuery(Database database, long txid) {
        return null;
    }
}
