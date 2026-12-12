package diesel.index;

import diesel.Table;
import diesel.mvcc.VisibilityMap;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * Executes an index-only scan: reads the query's values from a covering index
 * instead of the table row ("heap").
 *
 * <p>Every candidate row still goes through the normal MVCC visibility check.
 * When the table's {@link VisibilityMap} marks the row's logical page as
 * fully committed and older than the reader's snapshot, that check is a
 * constant-time fast path inside {@link Table}; the executor itself performs
 * no per-row heap read in either case.
 */
public final class IndexOnlyScanExecutor {

    private IndexOnlyScanExecutor() {
    }

    /**
     * Materialises the covered values for the given raw row indices.
     *
     * @param table     the table owning the index
     * @param index     the covering index (key + INCLUDE columns)
     * @param rowIndices sorted, distinct raw row indices
     * @return visible rows built solely from index-stored values
     */
    public static List<Map<String, Object>> scan(Table table, CoveringIndex index,
                                                  Collection<Integer> rowIndices) {
        List<Map<String, Object>> rows = new ArrayList<>(rowIndices.size());
        int tableSize = table.getRawRowCount();
        for (int idx : rowIndices) {
            if (idx < 0 || idx >= tableSize) {
                continue;
            }
            Map<String, Object> covered = index.getCoveredValues(idx);
            if (covered == null || !table.isRowVisibleToReader(idx)) {
                continue;
            }
            rows.add(table.getVisibleRowForReader(idx, covered));
        }
        return rows;
    }
}
