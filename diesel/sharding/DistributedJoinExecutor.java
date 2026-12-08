package diesel.sharding;

import java.util.ArrayList;
import java.util.List;

public final class DistributedJoinExecutor {
    public static List<ShardRouter.Target> coLocatedTargets(ShardedTableDefinition left,
                                                            ShardedTableDefinition right,
                                                            String sql, Object key) {
        List<ShardRouter.Target> targets = new ArrayList<>();
        List<ShardPlacement> placements = key == null ? left.getPlacements() : List.of(left.placementFor(key));
        for (ShardPlacement placement : placements) {
            ShardPlacement peer = ColocatedJoinChecker.placementFor(right, placement.getShardId());
            if (peer == null) {
                throw new IllegalStateException("Missing co-located placement for shard " + placement.getShardId());
            }
            String rewritten = BroadcastJoinExecutor.rewriteTables(sql, left.getTableName(),
                    placement.getPhysicalTable(), right.getTableName(), peer.getPhysicalTable());
            targets.add(new ShardRouter.Target(placement, rewritten));
        }
        return targets;
    }

    public static Object execute(ShardManager manager, DistributedJoinPlanner.JoinPlan plan) {
        List<Object> rows = new ArrayList<>();
        for (ShardRouter.Target target : plan.targets()) {
            Object result = manager.executeOnNode(target.placement, target.sql);
            if (result instanceof List<?> list) {
                rows.addAll(list);
            } else if (result != null) {
                rows.add(result);
            }
        }
        return rows;
    }

    private DistributedJoinExecutor() {
    }
}
