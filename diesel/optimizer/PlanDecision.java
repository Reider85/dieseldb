package diesel.optimizer;

public final class PlanDecision {
    private final String tableName;
    private final AccessPath accessPath;
    private final boolean unnested;
    private final long statsVersion;
    private final String costBreakdown;

    public PlanDecision(String tableName, AccessPath accessPath, boolean unnested,
                        long statsVersion, String costBreakdown) {
        this.tableName = tableName;
        this.accessPath = accessPath;
        this.unnested = unnested;
        this.statsVersion = statsVersion;
        this.costBreakdown = costBreakdown == null ? "" : costBreakdown;
    }

    public String getTableName() {
        return tableName;
    }

    public AccessPath getAccessPath() {
        return accessPath;
    }

    public boolean isUnnested() {
        return unnested;
    }

    public PlanDecision withUnnested(boolean value) {
        if (unnested == value) {
            return this;
        }
        return new PlanDecision(tableName, accessPath, value, statsVersion, costBreakdown);
    }

    public long getStatsVersion() {
        return statsVersion;
    }

    public String getCostBreakdown() {
        return costBreakdown;
    }

    public double getTotalCost() {
        return accessPath == null ? 0.0 : accessPath.getTotalCost();
    }

    public long getEstimatedRows() {
        return accessPath == null ? 0L : accessPath.getEstimatedRows();
    }

    @Override
    public String toString() {
        return "PlanDecision{table=" + tableName + ", path=" + (accessPath == null ? "none" : accessPath.describe())
                + ", cost=" + getTotalCost() + ", rows=" + getEstimatedRows()
                + ", unnested=" + unnested + "}";
    }
}
