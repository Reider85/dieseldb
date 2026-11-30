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
        evaluate(orderedPartition, outputKey, new WindowFrameEvaluator(
                WindowFrameSpec.defaultFrame(), (left, right) -> 0, List.of(), List.of()));
    }

    @Override
    public void evaluate(List<Map<String, Object>> orderedPartition, String outputKey,
                         WindowFrameEvaluator frameEvaluator) {
        for (int i = 0; i < orderedPartition.size(); i++) {
            int[] bounds = frameEvaluator.boundsAt(i, orderedPartition);
            Object value = bounds[0] < bounds[1]
                    ? orderedPartition.get(bounds[1] - 1).get(valueColumn) : null;
            orderedPartition.get(i).put(outputKey, value);
        }
    }
}
