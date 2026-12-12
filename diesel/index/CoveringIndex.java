package diesel.index;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Covering-index contract used by {@link IndexOnlyScanExecutor}.
 *
 * <p>A covering index stores the values of extra (INCLUDE) columns alongside
 * the indexed key, so a query whose required columns are all covered can be
 * answered without reading the table row (the "heap").
 *
 * @see diesel.CoveringBTreeIndex
 */
public interface CoveringIndex {

    /** @return true when every required column is stored in this index */
    boolean coversColumns(Set<String> requiredColumns);

    /** @return the index-stored values for a raw row index, or null when absent */
    Map<String, Object> getCoveredValues(int rowIndex);

    /** @return the INCLUDE column names, excluding the index key column */
    List<String> getCoverColumns();

    /** @return the index key column name */
    String getIndexColumn();
}
