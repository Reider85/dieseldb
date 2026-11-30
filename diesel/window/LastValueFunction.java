package diesel.window;

import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class LastValueFunction implements WindowFunction {
    private final String valueColumn;

    public LastValueFunction(String valueColumn) {
        this.valueColumn = Objects.requireNonNull(valueColumn, "valueColumn must not be null");
    }

    @Override
    public void evaluate(List<Map<String, Object>> orderedPartition, String outputKey) {
        if (orderedPartition.isEmpty()) {
            return;
        }
        Object last = orderedPartition.get(orderedPartition.size() - 1).get(valueColumn);
        for (Map<String, Object> row : orderedPartition) {
            row.put(outputKey, last);
        }
    }
}
