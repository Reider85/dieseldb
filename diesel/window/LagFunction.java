package diesel.window;

import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class LagFunction implements WindowFunction {
    private final String valueColumn;
    private final int offset;
    private final Object defaultValue;

    public LagFunction(String valueColumn, int offset, Object defaultValue) {
        this.valueColumn = Objects.requireNonNull(valueColumn, "valueColumn must not be null");
        if (offset < 0) {
            throw new IllegalArgumentException("LAG offset must not be negative: " + offset);
        }
        this.offset = offset;
        this.defaultValue = defaultValue;
    }

    @Override
    public void evaluate(List<Map<String, Object>> orderedPartition, String outputKey) {
        for (int i = 0; i < orderedPartition.size(); i++) {
            int source = i - offset;
            Object value = source >= 0 ? orderedPartition.get(source).get(valueColumn) : defaultValue;
            orderedPartition.get(i).put(outputKey, value);
        }
    }
}
