package diesel.executor.parallel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("query")
class RangeSplitTest {

    @Test
    void rangesAreDisjointAndCoverTheWholeTable() {
        for (int rows : new int[] { 1, 2, 7, 100, 1001 }) {
            for (int workers : new int[] { 1, 2, 3, 8 }) {
                List<RangeSplitter.Range> ranges = RangeSplitter.split(rows, workers);
                assertEquals(Math.min(rows, workers), ranges.size());
                boolean[] seen = new boolean[rows];
                int previousEnd = 0;
                for (RangeSplitter.Range range : ranges) {
                    assertEquals(previousEnd, range.start());
                    assertTrue(range.size() > 0);
                    for (int row = range.start(); row < range.endExclusive(); row++) {
                        assertTrue(!seen[row], "duplicate row " + row);
                        seen[row] = true;
                    }
                    previousEnd = range.endExclusive();
                }
                assertEquals(rows, previousEnd);
                for (boolean rowSeen : seen) {
                    assertTrue(rowSeen, "uncovered row");
                }
            }
        }
    }

    @Test
    void sizesDifferByAtMostOne() {
        List<RangeSplitter.Range> ranges = RangeSplitter.split(1001, 8);
        int min = ranges.stream().mapToInt(RangeSplitter.Range::size).min().orElseThrow();
        int max = ranges.stream().mapToInt(RangeSplitter.Range::size).max().orElseThrow();
        assertEquals(1, max - min);
        assertEquals(1001, ranges.stream().mapToInt(RangeSplitter.Range::size).sum());
    }

    @Test
    void emptyTableHasNoRangesAndInvalidInputsAreRejected() {
        assertTrue(RangeSplitter.split(0, 4).isEmpty());
        assertThrows(IllegalArgumentException.class, () -> RangeSplitter.split(-1, 2));
        assertThrows(IllegalArgumentException.class, () -> RangeSplitter.split(10, 0));
    }
}
