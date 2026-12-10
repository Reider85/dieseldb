package diesel.executor.parallel;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Splits a table's raw row-id space into disjoint, ordered ranges (prompt4 #132). */
public final class RangeSplitter {

    private RangeSplitter() {
        throw new AssertionError("Utility class, do not instantiate");
    }

    /** A half-open raw row-id range {@code [start, endExclusive)}. */
    public record Range(int start, int endExclusive) {
        public Range {
            if (start < 0 || endExclusive < start) {
                throw new IllegalArgumentException("Invalid range: [" + start + ", " + endExclusive + ")");
            }
        }

        public int size() {
            return endExclusive - start;
        }
    }

    /**
     * Splits {@code rowCount} row-ids into at most {@code workers} ranges. The
     * ranges are non-overlapping, returned in row-id order and together cover
     * {@code [0, rowCount)} exactly; the remainder is spread over the first
     * ranges so sizes differ by at most one.
     */
    public static List<Range> split(int rowCount, int workers) {
        if (rowCount < 0) {
            throw new IllegalArgumentException("Row count must not be negative: " + rowCount);
        }
        if (workers <= 0) {
            throw new IllegalArgumentException("Worker count must be positive: " + workers);
        }
        if (rowCount == 0) {
            return List.of();
        }
        int rangeCount = Math.min(workers, rowCount);
        int base = rowCount / rangeCount;
        int remainder = rowCount % rangeCount;
        List<Range> ranges = new ArrayList<>(rangeCount);
        int start = 0;
        for (int i = 0; i < rangeCount; i++) {
            int end = start + base + (i < remainder ? 1 : 0);
            ranges.add(new Range(start, end));
            start = end;
        }
        return List.copyOf(ranges);
    }
}
