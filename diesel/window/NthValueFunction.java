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
        evaluate(orderedPartition, outputKey, new WindowFrameEvaluator(
                WindowFrameSpec.defaultFrame(), (left, right) -> 0, List.of(), List.of()));
    }

    @Override
    public void evaluate(List<Map<String, Object>> orderedPartition, String outputKey,
                         WindowFrameEvaluator frameEvaluator) {
        for (int i = 0; i < orderedPartition.size(); i++) {
            int[] bounds = frameEvaluator.boundsAt(i, orderedPartition);
            int target = bounds[0] + position - 1;
            Object value = target < bounds[1]
                    ? orderedPartition.get(target).get(valueColumn) : null;
            orderedPartition.get(i).put(outputKey, value);
        }
    }
}
