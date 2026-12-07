package diesel.sharding;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;

public final class ShardPlacement {
    private final int shardId;
    private final String nodeId;
    private final String host;
    private final int port;
    private final String physicalTable;

    public ShardPlacement(int shardId, String nodeId, String host, int port, String physicalTable) {
        this.shardId = shardId;
        this.nodeId = nodeId;
        this.host = host;
        this.port = port;
        this.physicalTable = physicalTable;
    }

    public int getShardId() {
        return shardId;
    }

    public String getNodeId() {
        return nodeId;
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    public String getPhysicalTable() {
        return physicalTable;
    }

    public String endpoint() {
        return host + ":" + port;
    }

    public static int shardFor(Object key, int shardCount) {
        if (shardCount <= 0) {
            throw new IllegalArgumentException("shard_count must be positive");
        }
        String canonical = canonical(key);
        long hash = 0xcbf29ce484222325L;
        for (byte b : canonical.getBytes(StandardCharsets.UTF_8)) {
            hash ^= b & 0xffL;
            hash *= 0x100000001b3L;
        }
        return (int) Math.floorMod(hash, shardCount);
    }

    private static String canonical(Object key) {
        if (key == null) {
            return "NULL";
        }
        if (key instanceof Number number) {
            return new BigDecimal(number.toString()).stripTrailingZeros().toPlainString();
        }
        return String.valueOf(key);
    }
}
