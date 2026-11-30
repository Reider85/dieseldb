package diesel.window;

import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class LeadFunction implements WindowFunction {
    private final String valueColumn;
    private final int offset;
    private final Object defaultValue;

    public LeadFunction(String valueColumn, int offset, Object defaultValue) {
        this.valueColumn = Objects.requireNonNull(valueColumn, "valueColumn must not be null");
        if (offset < 0) {
            throw new IllegalArgumentException("LEAD offset must not be negative: " + offset);
        }
        this.offset = offset;
        this.defaultValue = defaultValue;
    }

    @Override
    public void evaluate(List<Map<String, Object>> orderedPartition, String outputKey) {
        int total = orderedPartition.size();
        for (int i = 0; i < total; i++) {
            int target = i + offset;
            Object value = target < total ? orderedPartition.get(target).get(valueColumn) : defaultValue;
            orderedPartition.get(i).put(outputKey, value);
        }
    }
}
