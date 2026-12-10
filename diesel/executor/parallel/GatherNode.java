package diesel.executor.parallel;

import java.util.ArrayList;
import java.util.List;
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
