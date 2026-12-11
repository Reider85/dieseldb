package diesel.executor.parallel;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Gather node for parallel scans (prompt4 #132): concatenates per-range result
 * lists in range order, independently of the order in which workers finished.
 * Empty parts are allowed and no row is emitted twice when ranges are disjoint.
 */
public final class GatherNode {

    private GatherNode() {
        throw new AssertionError("Utility class, do not instantiate");
    }

    /**
     * Merges per-range partial aggregates into final result rows in range
     * order. SUM/COUNT are added, MIN/MAX reduced, and AVG derived from the
     * merged SUM and COUNT; GROUP BY groups are merged by key without
     * duplicates (prompt4 #133).
     */
    public static List<Map<String, Object>> mergeAggregates(List<PartialAggregate> parts,
                                                             List<PartialAggregate.Spec> specs,
                                                             List<String> groupOutputs,
                                                             List<String> selectedColumns) {
        return AggregateMerger.merge(parts, specs, groupOutputs, selectedColumns);
    }

    public static <T> List<T> gather(List<List<T>> parts) {
        Objects.requireNonNull(parts, "parts");
        long total = 0L;
        for (List<T> part : parts) {
            if (part != null) {
                total += part.size();
            }
        }
        if (total > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Gathered rows exceed list capacity: " + total);
        }
        List<T> merged = new ArrayList<>((int) total);
        for (List<T> part : parts) {
            if (part != null) {
                merged.addAll(part);
            }
        }
        return merged;
    }
}
