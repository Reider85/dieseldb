package diesel.window;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class RankFunction implements WindowFunction {
    private final Comparator<Map<String, Object>> orderComparator;

    public RankFunction(Comparator<Map<String, Object>> orderComparator) {
        this.orderComparator = Objects.requireNonNull(orderComparator, "orderComparator must not be null");
    }

    @Override
    public void evaluate(List<Map<String, Object>> orderedPartition, String outputKey) {
        long rank = 0;
        Map<String, Object> previous = null;
        for (int i = 0; i < orderedPartition.size(); i++) {
            Map<String, Object> row = orderedPartition.get(i);
            if (i == 0 || orderComparator.compare(previous, row) != 0) {
                rank = i + 1L;
            }
            row.put(outputKey, rank);
            previous = row;
        }
    }
}
