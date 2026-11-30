package diesel.window;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class DenseRankFunction implements WindowFunction {
    private final Comparator<Map<String, Object>> orderComparator;

    public DenseRankFunction(Comparator<Map<String, Object>> orderComparator) {
        this.orderComparator = Objects.requireNonNull(orderComparator, "orderComparator must not be null");
    }

    @Override
    public void evaluate(List<Map<String, Object>> orderedPartition, String outputKey) {
        long rank = 0;
        Map<String, Object> previous = null;
        for (Map<String, Object> row : orderedPartition) {
            if (previous == null || orderComparator.compare(previous, row) != 0) {
                rank++;
            }
            row.put(outputKey, rank);
            previous = row;
        }
    }
}
