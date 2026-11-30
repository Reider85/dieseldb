package diesel.window;

import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class NthValueFunction implements WindowFunction {
    private final String valueColumn;
    private final int position;

    public NthValueFunction(String valueColumn, int position) {
        this.valueColumn = Objects.requireNonNull(valueColumn, "valueColumn must not be null");
        if (position <= 0) {
            throw new IllegalArgumentException("NTH_VALUE position must be positive: " + position);
        }
        this.position = position;
    }

    @Override
    public void evaluate(List<Map<String, Object>> orderedPartition, String outputKey) {
        Object value = position <= orderedPartition.size()
                ? orderedPartition.get(position - 1).get(valueColumn) : null;
        for (Map<String, Object> row : orderedPartition) {
            row.put(outputKey, value);
        }
    }
}
