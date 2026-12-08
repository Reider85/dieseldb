package diesel.sharding;

import diesel.tx.TransactionParticipant;

/**
 * A shard connection used as a 2PC participant.
 */
public final class ShardParticipant implements TransactionParticipant {
    private final ShardManager manager;
    private final ShardPlacement placement;

    public ShardParticipant(ShardManager manager, ShardPlacement placement) {
        this.manager = manager;
        this.placement = placement;
    }

    @Override
    public String id() {
        return placement.getNodeId();
    }

    @Override
    public Object execute(String sql) {
        return manager.executeOnNode(placement, sql);
    }
}
