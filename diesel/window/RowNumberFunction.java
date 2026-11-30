package diesel.window;

import java.util.List;
import java.util.Map;

public final class RowNumberFunction implements WindowFunction {
    @Override
    public void evaluate(List<Map<String, Object>> orderedPartition, String outputKey) {
        for (int i = 0; i < orderedPartition.size(); i++) {
            orderedPartition.get(i).put(outputKey, (long) (i + 1));
        }
    }
}
