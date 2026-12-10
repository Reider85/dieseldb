package diesel.optimizer;

import diesel.Table;
import java.util.Iterator;

public final class AdaptiveJoinExecutor {

    public record Decision(JoinAlgorithm algorithm, long buildRows, long threshold) {
        public boolean switchedToNestedLoop() {
            return algorithm == JoinAlgorithm.NESTED_LOOP;
        }
    }

    private AdaptiveJoinExecutor() {
    }

    public static long countRows(Iterator<?> rows) {
        long count = 0;
        while (rows.hasNext()) {
            rows.next();
            count++;
        }
        return count;
    }

    public static long countVisibleRows(Table table) {
        long[] visible = {0};
        table.withReadLock(() -> {
            long count = 0;
            int rawRows = table.getRawRowCount();
            for (int i = 0; i < rawRows; i++) {
                if (table.isRowVisibleToReader(i)) {
                    count++;
                }
            }
            visible[0] = count;
        });
        return visible[0];
    }

    public static Decision choose(long buildRows, long threshold) {
        JoinAlgorithm algorithm = buildRows < threshold
                ? JoinAlgorithm.HASH : JoinAlgorithm.NESTED_LOOP;
        return new Decision(algorithm, buildRows, threshold);
    }

    public static Decision decide(long buildRows, long threshold) {
        return choose(buildRows, threshold);
    }
}
