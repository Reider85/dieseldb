package diesel.window;

import java.util.List;
import java.util.Map;

public interface WindowFunction {
    void evaluate(List<Map<String, Object>> orderedPartition, String outputKey);
}
