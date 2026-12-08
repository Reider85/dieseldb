package diesel.sharding;

import java.util.ArrayList;
import java.util.List;

public final class ShardedTableDefinition {
    private final String tableName;
    private final String shardKey;
    private final int shardCount;
    private final String tablePrefix;
    private final String columnsSql;
    private final String nodeSpec;
    private final boolean broadcast;
    private final List<ShardPlacement> placements = new ArrayList<>();

    public ShardedTableDefinition(String tableName, String shardKey, int shardCount,
                                  String tablePrefix, String columnsSql, String nodeSpec) {
        this(tableName, shardKey, shardCount, tablePrefix, columnsSql, nodeSpec, false);
    }

    public ShardedTableDefinition(String tableName, String shardKey, int shardCount,
                                  String tablePrefix, String columnsSql, String nodeSpec,
                                  boolean broadcast) {
        this.tableName = tableName;
        this.shardKey = shardKey;
        this.shardCount = shardCount;
        this.tablePrefix = tablePrefix;
        this.columnsSql = columnsSql;
        this.nodeSpec = nodeSpec;
        this.broadcast = broadcast;
    }

    public String getTableName() {
        return tableName;
    }

    public String getShardKey() {
        return shardKey;
    }

    public int getShardCount() {
        return shardCount;
    }

    public String getTablePrefix() {
        return tablePrefix;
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

    public List<ShardPlacement> getPlacements() {
        return List.copyOf(placements);
    }

    public void addPlacement(ShardPlacement placement) {
        placements.add(placement);
    }

    public ShardPlacement placementFor(Object key) {
        int shardId = ShardPlacement.shardFor(key, shardCount);
        for (ShardPlacement placement : placements) {
            if (placement.getShardId() == shardId) {
                return placement;
            }
        }
        throw new IllegalStateException("Missing placement for shard " + shardId + " of " + tableName);
    }
}
