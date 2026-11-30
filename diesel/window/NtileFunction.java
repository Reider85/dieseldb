package diesel.window;

import java.util.List;
import java.util.Map;

public final class NtileFunction implements WindowFunction {
    private final int buckets;

    public NtileFunction(int buckets) {
        if (buckets <= 0) {
            throw new IllegalArgumentException("NTILE bucket count must be positive: " + buckets);
        }
        this.buckets = buckets;
    }

    @Override
    public void evaluate(List<Map<String, Object>> orderedPartition, String outputKey) {
        int total = orderedPartition.size();
        int base = total / buckets;
        int remainder = total % buckets;
        int wideRows = remainder * (base + 1);
        for (int i = 0; i < total; i++) {
            int bucket = i < wideRows ? i / (base + 1) + 1
                    : remainder + (i - wideRows) / base + 1;
            orderedPartition.get(i).put(outputKey, (long) bucket);
        }
    }
}
