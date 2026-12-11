package diesel.optimizer;

import diesel.ConfigLoader;
import diesel.Table;
import diesel.executor.parallel.AdaptiveParallelismDecider;

/**
 * CBO cost model for R3-040 step 3 (prompt4 #134). Compares the cost of the
 * chosen sequential access path with the cost of spreading the same scan over
 * several workers, including a per-worker setup cost and a per-tuple hand-off
 * cost. Used together with {@link AdaptiveParallelismDecider} to decide whether
 * a SELECT runs sequentially or in parallel.
 */
public final class ParallelCostModel {

    public static final String PARALLEL_SETUP_COST = "parallel_setup_cost";
    public static final String PARALLEL_TUPLE_COST = "parallel_tuple_cost";

    private static final double DEFAULT_PARALLEL_SETUP_COST = 1000.0;
    private static final double DEFAULT_PARALLEL_TUPLE_COST = 0.001;

    public record Decision(boolean parallel, int workers, double sequentialCost, double parallelCost,
                           long rows, long threshold) {
        public boolean sequential() {
            return !parallel;
        }
    }

    private final double setupCost;
    private final double tupleCost;

    public ParallelCostModel() {
        this(configDouble(PARALLEL_SETUP_COST, DEFAULT_PARALLEL_SETUP_COST),
                configDouble(PARALLEL_TUPLE_COST, DEFAULT_PARALLEL_TUPLE_COST));
    }

    public ParallelCostModel(double setupCost, double tupleCost) {
        this.setupCost = setupCost;
        this.tupleCost = tupleCost;
    }

    public static ParallelCostModel fromConfig() {
        return new ParallelCostModel();
    }

    public double getSetupCost() {
        return setupCost;
    }

    public double getTupleCost() {
        return tupleCost;
    }

    private static double configDouble(String key, double defaultValue) {
        String property = System.getProperty(key);
        if (property != null && !property.isBlank()) {
            try {
                return Double.parseDouble(property.trim());
            } catch (NumberFormatException ignored) {
                return defaultValue;
            }
        }
        return ConfigLoader.getDouble(key, defaultValue);
    }

    /**
     * Chooses sequential or parallel execution. A decision is parallel only
     * when the adaptive cardinality gate passes and the estimated parallel
     * cost is strictly lower than the sequential access path cost.
     */
    public Decision choose(Table table, CostEstimator estimator, AccessPath path, int workers) {
        long rows = Math.max(0L, table == null ? 0L : table.getLiveRowCount());
        long threshold = ConfigLoader.getParallelAdaptiveCardinalityThreshold();
        int effectiveWorkers = Math.max(1, workers);
        AdaptiveParallelismDecider.Decision adaptive =
                AdaptiveParallelismDecider.decide(rows, threshold, effectiveWorkers);

        double pages = table == null ? 1.0 : CostEstimator.estimatePages(table, rows);
        double sequentialCost = path != null ? path.getTotalCost()
                : pages * estimator.getSeqPageCost() + rows * estimator.getCpuTupleCost();
        double parallelCost = setupCost
                + (pages / effectiveWorkers) * estimator.getSeqPageCost()
                + (rows / (double) effectiveWorkers) * estimator.getCpuTupleCost()
                + rows * tupleCost;

        boolean parallel = adaptive.parallel() && effectiveWorkers > 1 && parallelCost < sequentialCost;
        return new Decision(parallel, effectiveWorkers, sequentialCost, parallelCost, rows, threshold);
    }
}
