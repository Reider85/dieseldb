package diesel.sharding;

import java.util.Collection;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public final class ShardMap {
    public static final String DEFINITIONS_TABLE = "DIESEL_SHARDED_TABLES";
    public static final String PLACEMENTS_TABLE = "DIESEL_SHARD_MAP";

    private final Map<String, ShardedTableDefinition> definitions = new ConcurrentHashMap<>();

    public void register(ShardedTableDefinition definition) {
        definitions.put(key(definition.getTableName()), definition);
    }

    public void remove(String tableName) {
        definitions.remove(key(tableName));
    }

    public void clear() {
        definitions.clear();
    }

    public ShardedTableDefinition get(String tableName) {
        return definitions.get(key(tableName));
    }

    public boolean isSharded(String tableName) {
        return tableName != null && definitions.containsKey(key(tableName));
    }

    public Collection<ShardedTableDefinition> all() {
        return definitions.values();
    }

    private static String key(String tableName) {
        return tableName == null ? "" : tableName.toUpperCase(Locale.ROOT);
    }
}
