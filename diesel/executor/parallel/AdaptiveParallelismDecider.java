package diesel.executor.parallel;

import diesel.ConfigLoader;
import diesel.Table;

/**
 * Adaptive parallelism gate for R3-040 step 3 (prompt4 #134). Small tables do
 * not pay the worker/setup overhead: parallelism is used only when the live
 * cardinality reaches the configured threshold and more than one worker is
 * requested.
 */
public final class AdaptiveParallelismDecider {

    public record Decision(boolean parallel, long rows, long threshold, int workers) {
        public boolean sequential() {
            return !parallel;
        }
    }

    private AdaptiveParallelismDecider() {
        throw new AssertionError("Utility class, do not instantiate");
    }

    public static long cardinality(Table table) {
        return table == null ? 0L : Math.max(0L, table.getLiveRowCount());
    }

    public static Decision decide(Table table, int workers) {
        return decide(cardinality(table), ConfigLoader.getParallelAdaptiveCardinalityThreshold(), workers);
    }

    public static Decision decide(long rows, long threshold, int workers) {
        return new Decision(workers > 1 && rows >= threshold, rows, threshold, workers);
    }
}
