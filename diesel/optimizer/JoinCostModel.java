package diesel.optimizer;

import diesel.Table;

import java.util.Locale;
import java.util.Map;
import java.util.Objects;

public final class JoinCostModel {
    public static final double HASH_BUILD_STARTUP_COST = 10.0;
    private static final int DEFAULT_ROW_BYTES = 64;

    public record JoinCost(JoinAlgorithm algorithm, double cost, long estimatedRows) {}

    private final CostEstimator estimator;

    public JoinCostModel(CostEstimator estimator) {
        this.estimator = Objects.requireNonNull(estimator, "CostEstimator must not be null");
    }

    public static JoinCostModel fromConfig() {
        return new JoinCostModel(CostEstimator.fromConfig());
    }

    public CostEstimator estimator() {
        return estimator;
    }

    public double nestedLoopCost(long outerRows, long innerRows) {
        return (double) Math.max(0, outerRows) * Math.max(0, innerRows) * estimator.getCpuTupleCost();
    }

    public double hashJoinCost(long outerRows, long innerRows) {
        long buildRows = Math.max(0, outerRows);
        long probeRows = Math.max(0, innerRows);
        double buildPages = Math.max(1, Math.ceil((double) buildRows * DEFAULT_ROW_BYTES
                / CostEstimator.PAGE_SIZE_BYTES));
        return HASH_BUILD_STARTUP_COST + buildPages * estimator.getSeqPageCost()
                + (double) (buildRows + probeRows) * estimator.getCpuTupleCost();
    }

    public double mergeJoinCost(long outerRows, long innerRows) {
        return (double) (Math.max(0, outerRows) + Math.max(0, innerRows)) * estimator.getCpuTupleCost();
    }

    public long estimateJoinRows(long leftRows, long rightRows, long leftDistinct, long rightDistinct) {
        long left = Math.max(0, leftRows);
        long right = Math.max(0, rightRows);
        long distinct = Math.max(leftDistinct > 0 ? leftDistinct : left,
                rightDistinct > 0 ? rightDistinct : right);
        // Guard the division explicitly; distinct == 0 implies left == 0 and right == 0.
        double rows = distinct > 0 ? (double) left * (double) right / distinct : 0.0;
        double upperBound = (double) left * (double) right;
        return rows <= 0 ? 0 : Math.round(Math.min(upperBound, rows));
    }

    public JoinCost choose(long outerRows, long innerRows, boolean supportsMerge) {
        long estimatedRows = estimateJoinRows(outerRows, innerRows, 0, 0);
        JoinCost best = new JoinCost(JoinAlgorithm.HASH, hashJoinCost(outerRows, innerRows), estimatedRows);
        if (supportsMerge) {
            double mergeCost = mergeJoinCost(outerRows, innerRows);
            if (mergeCost < best.cost()) {
                best = new JoinCost(JoinAlgorithm.MERGE, mergeCost, estimatedRows);
            }
        }
        double nestedLoopCost = nestedLoopCost(outerRows, innerRows);
        if (nestedLoopCost < best.cost()) {
            best = new JoinCost(JoinAlgorithm.NESTED_LOOP, nestedLoopCost, estimatedRows);
        }
        return best;
    }

    public JoinAlgorithm chooseAlgorithm(long outerRows, long innerRows, boolean supportsMerge) {
        return choose(outerRows, innerRows, supportsMerge).algorithm();
    }

    public boolean hasStatistics(Table table) {
        if (table == null) {
            return false;
        }
        Map<String, ColumnStatistics> stats = table.getColumnStatistics();
        return stats != null && !stats.isEmpty();
    }

    public boolean hasColumnStatistics(Table table, String column) {
        if (table == null || column == null) {
            return false;
        }
        Map<String, ColumnStatistics> stats = table.getColumnStatistics();
        if (stats == null || stats.isEmpty()) {
            return false;
        }
        String simple = column.contains(".") ? column.substring(column.lastIndexOf('.') + 1) : column;
        return stats.containsKey(simple.trim().toUpperCase(Locale.ROOT));
    }

    public long distinctCount(Table table, String column) {
        if (!hasColumnStatistics(table, column)) {
            return 0;
        }
        String simple = column.contains(".") ? column.substring(column.lastIndexOf('.') + 1) : column;
        ColumnStatistics stats = table.getColumnStatistics().get(simple.trim().toUpperCase(Locale.ROOT));
        return stats == null ? 0 : stats.getDistinctCount();
    }
}
