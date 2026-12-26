package diesel.sharding;

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class ColocatedJoinChecker {
    private static final Pattern ON_EQUALS = Pattern.compile(
            "(?i)\\bON\\s+(?:(?:\"[^\"]+\"|\\w+)\\.)?(?:\"([^\"]+)\"|(\\w+))\\s*=\\s*"
                    + "(?:(?:\"[^\"]+\"|\\w+)\\.)?(?:\"([^\"]+)\"|(\\w+))");

    public static boolean areColocated(ShardedTableDefinition left, ShardedTableDefinition right, String joinKey) {
        if (left == null || right == null || left.isBroadcast() || right.isBroadcast()) {
            return false;
        }
        if (!left.getShardKey().equalsIgnoreCase(right.getShardKey())
                || left.getShardCount() != right.getShardCount()) {
            return false;
        }
        for (ShardPlacement placement : left.getPlacements()) {
            ShardPlacement peer = placementFor(right, placement.getShardId());
            if (peer == null || !peer.getNodeId().equals(placement.getNodeId())) {
                return false;
            }
        }
        return joinKey == null || joinKeyMatches(joinKey, left.getShardKey(), right.getShardKey());
    }

    public static String[] joinKeyColumns(String sql) {
        Matcher matcher = ON_EQUALS.matcher(sql == null ? "" : sql);
        if (!matcher.find()) {
            return new String[0];
        }
        String left = matcher.group(1) != null ? matcher.group(1) : matcher.group(2);
        String right = matcher.group(3) != null ? matcher.group(3) : matcher.group(4);
        return new String[]{left, right};
    }

    public static ShardPlacement placementFor(ShardedTableDefinition definition, int shardId) {
        for (ShardPlacement placement : definition.getPlacements()) {
            if (placement.getShardId() == shardId) {
                return placement;
            }
        }
        return null;
    }

    private static boolean joinKeyMatches(String joinKey, String leftKey, String rightKey) {
        String[] columns = joinKey.split("\\s*=\\s*", -1);
        if (columns.length != 2) {
            return false;
        }
        return matchesSide(columns[0], leftKey, rightKey) && matchesSide(columns[1], leftKey, rightKey);
    }

    private static boolean matchesSide(String side, String leftKey, String rightKey) {
        String column = side.substring(side.lastIndexOf('.') + 1).replace("\"", "").toUpperCase(Locale.ROOT);
        return column.equals(leftKey.toUpperCase(Locale.ROOT)) || column.equals(rightKey.toUpperCase(Locale.ROOT));
    }

    private ColocatedJoinChecker() {
    }
}
