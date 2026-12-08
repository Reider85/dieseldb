package diesel.sharding;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class BroadcastJoinExecutor {
    public static List<ShardRouter.Target> targets(ShardedTableDefinition fact,
                                                   ShardedTableDefinition dimension,
                                                   String sql, Object key) {
        List<ShardRouter.Target> targets = new ArrayList<>();
        List<ShardPlacement> factPlacements = key == null ? fact.getPlacements()
                : List.of(fact.placementFor(key));
        for (ShardPlacement factPlacement : factPlacements) {
            ShardPlacement dimPlacement = placementOnNode(dimension, factPlacement.getNodeId());
            if (dimPlacement == null) {
                throw new IllegalStateException("Broadcast table " + dimension.getTableName()
                        + " has no copy on " + factPlacement.getNodeId());
            }
            String rewritten = rewriteTables(sql, fact.getTableName(), factPlacement.getPhysicalTable(),
                    dimension.getTableName(), dimPlacement.getPhysicalTable());
            targets.add(new ShardRouter.Target(factPlacement, rewritten));
        }
        return targets;
    }

    public static ShardPlacement placementOnNode(ShardedTableDefinition definition, String nodeId) {
        for (ShardPlacement placement : definition.getPlacements()) {
            if (placement.getNodeId().equals(nodeId)) {
                return placement;
            }
        }
        return null;
    }

    public static String rewriteTables(String sql, String firstTable, String firstPhysical,
                                       String secondTable, String secondPhysical) {
        String pattern = "(?i)(\\b(?:FROM|JOIN)\\s+)\"(" + Pattern.quote(firstTable) + "|"
                + Pattern.quote(secondTable) + ")\"(?=\\s|$|[,;])|(?i)(\\b(?:FROM|JOIN)\\s+)("
                + Pattern.quote(firstTable) + "|" + Pattern.quote(secondTable) + ")(?=\\s|$|[,;])";
        Matcher matcher = Pattern.compile(pattern).matcher(sql);
        StringBuilder result = new StringBuilder();
        int cursor = 0;
        while (matcher.find()) {
            String prefix = matcher.group(1) != null ? matcher.group(1) : matcher.group(3);
            String name = matcher.group(2) != null ? matcher.group(2) : matcher.group(4);
            String physical = name.equalsIgnoreCase(firstTable) ? firstPhysical : secondPhysical;
            result.append(sql, cursor, matcher.start()).append(prefix).append(physical);
            cursor = matcher.end();
        }
        result.append(sql.substring(cursor));
        return result.toString();
    }

    private BroadcastJoinExecutor() {
    }
}
