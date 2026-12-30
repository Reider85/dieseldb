package diesel.sharding;

import diesel.CreateShardedTableQuery;
import diesel.DatabaseClient;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public final class ShardManager {
    private static final String USER_PROPERTY = "sharding.user";
    private static final String PASSWORD_PROPERTY = "sharding.password";
    private static final String NODES_PROPERTY = "sharding.nodes";

    private final ShardMap shardMap;
    private final Map<String, DatabaseClient> clients = new ConcurrentHashMap<>();

    public ShardManager(ShardMap shardMap) {
        this.shardMap = shardMap;
    }

    public ShardMap getShardMap() {
        return shardMap;
    }

    public synchronized void createShardedTable(CreateShardedTableQuery query) {
        String tableName = query.getTableName().toUpperCase(java.util.Locale.ROOT);
        if (shardMap.get(tableName) != null) {
            throw new IllegalArgumentException("Sharded table " + tableName + " already exists");
        }
        List<Endpoint> endpoints = endpoints(query.getNodeSpec());
        ShardedTableDefinition definition = new ShardedTableDefinition(tableName, query.getShardKey(),
                query.getShardCount(), "SHARD_" + tableName + "_", query.getColumnsSql(),
                query.getNodeSpec() == null ? "" : query.getNodeSpec(), query.isBroadcast());
        int placementCount = query.isBroadcast() ? endpoints.size() : query.getShardCount();
        for (int shardId = 0; shardId < placementCount; shardId++) {
            Endpoint endpoint = query.isBroadcast() ? endpoints.get(shardId) : endpoints.get(shardId % endpoints.size());
            String physicalTable = definition.getTablePrefix() + shardId;
            definition.addPlacement(new ShardPlacement(shardId,
                    "node-" + (endpoints.indexOf(endpoint) + 1),
                    endpoint.host(), endpoint.port(), physicalTable));
            executeOnNode(definition.getPlacements().get(shardId),
                    "CREATE TABLE " + physicalTable + " (" + query.getColumnsSql() + ")");
        }
        shardMap.register(definition);
    }

    public synchronized void dropShardedTable(String tableName) {
        ShardedTableDefinition definition = shardMap.get(tableName);
        if (definition == null) {
            throw new IllegalArgumentException("Sharded table " + tableName + " does not exist");
        }
        for (ShardPlacement placement : definition.getPlacements()) {
            executeOnNode(placement, "DROP TABLE IF EXISTS " + placement.getPhysicalTable());
        }
        shardMap.remove(tableName);
    }

    public Object execute(ShardRouter.Route route) {
        List<Object> rows = null;
        Object lastStatus = null;
        for (ShardRouter.Target target : route.targets) {
            Object result = executeOnNode(target.placement, target.sql);
            if (result instanceof List<?> list) {
                if (rows == null) {
                    rows = new ArrayList<>();
                }
                rows.addAll(list);
            } else {
                lastStatus = result;
            }
        }
        if (rows != null) {
            return rows;
        }
        if (route.fanOut) {
            return "OK: " + route.targets.size() + " shards";
        }
        return lastStatus == null ? "OK" : lastStatus;
    }

    public Object execute(DistributedQueryPlanner.Plan plan) {
        if (!plan.hasMerger()) {
            return execute(plan.route());
        }
        List<Object> shardResults = new ArrayList<>();
        for (ShardRouter.Target target : plan.route().targets) {
            shardResults.add(executeOnNode(target.placement, target.sql));
        }
        return plan.merge(shardResults);
    }

    public Object executeOnNode(ShardPlacement placement, String sql) {
        String clientKey = placement.getNodeId() + "@" + placement.endpoint();
        DatabaseClient client = connect(placement, clientKey);
        try {
            synchronized (client) {
                return client.executeQuery(sql);
            }
        } catch (RuntimeException e) {
            disconnect(clientKey, client);
            if (!isReadOnly(sql)) {
                throw e;
            }
            DatabaseClient retry = connect(placement, clientKey);
            try {
                synchronized (retry) {
                    return retry.executeQuery(sql);
                }
            } catch (RuntimeException retryFailure) {
                disconnect(clientKey, retry);
                throw retryFailure;
            }
        }
    }

    private static boolean isReadOnly(String sql) {
        String statement = sql.trim().toUpperCase(java.util.Locale.ROOT);
        return statement.startsWith("SELECT") || statement.startsWith("EXPLAIN")
                || statement.startsWith("SHOW");
    }

    private DatabaseClient connect(ShardPlacement placement, String clientKey) {
        return clients.computeIfAbsent(clientKey, ignored -> {
            String user = System.getProperty(USER_PROPERTY);
            String password = System.getProperty(PASSWORD_PROPERTY);
            DatabaseClient created = user == null
                    ? new DatabaseClient(placement.getHost(), placement.getPort())
                    : new DatabaseClient(placement.getHost(), placement.getPort(), user, password);
            created.connect();
            return created;
        });
    }

    public void disconnectNode(String nodeId) {
        List<String> keys = new ArrayList<>();
        for (String key : clients.keySet()) {
            if (key.startsWith(nodeId + "@")) {
                keys.add(key);
            }
        }
        for (String key : keys) {
            DatabaseClient client = clients.remove(key);
            if (client != null) {
                try {
                    client.disconnect();
                } catch (RuntimeException ignored) {
                    // intentionally empty: best-effort disconnect while evicting cached shard client
                }
            }
        }
    }

    private void disconnect(String clientKey, DatabaseClient client) {
        clients.remove(clientKey, client);
        try {
            client.disconnect();
        } catch (RuntimeException ignored) {
            // intentionally empty: best-effort disconnect; failure is non-fatal
        }
    }

    public void close() {
        for (DatabaseClient client : clients.values()) {
            try {
                client.disconnect();
            } catch (RuntimeException ignored) {
                // intentionally empty: best-effort disconnect of every client during shutdown
            }
        }
        clients.clear();
    }

    private static List<Endpoint> endpoints(String nodeSpec) {
        String spec = nodeSpec == null || nodeSpec.isBlank()
                ? System.getProperty(NODES_PROPERTY, "") : nodeSpec;
        if (spec.isBlank()) {
            throw new IllegalArgumentException(
                    "CREATE SHARDED TABLE requires WITH (nodes='host:port,...') or -Dsharding.nodes");
        }
        List<Endpoint> result = new ArrayList<>();
        for (String raw : spec.split(",")) {
            String part = raw.trim();
            int colon = part.lastIndexOf(':');
            if (colon <= 0 || colon == part.length() - 1) {
                throw new IllegalArgumentException("Invalid shard node endpoint: " + part);
            }
            int port;
            try {
                port = Integer.parseInt(part.substring(colon + 1).trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Invalid shard node port: " + part, e);
            }
            if (port <= 0 || port > 65535) {
                throw new IllegalArgumentException("Invalid shard node port: " + part);
            }
            result.add(new Endpoint(part.substring(0, colon).trim(), port));
        }
        if (result.isEmpty()) {
            throw new IllegalArgumentException("No shard nodes configured");
        }
        return result;
    }

    private record Endpoint(String host, int port) {
    }
}
