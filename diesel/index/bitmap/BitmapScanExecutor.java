package diesel.index.bitmap;

import diesel.Table;

import java.util.BitSet;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Turns a compressed bitmap into physical row ids and fetches the matching
 * rows from a table (Prompt4 #136, step 2/3).
 *
 * <p>Bit positions are physical row indexes in {@code [0, Table.getRawRowCount())}.
 * Deleted and MVCC-invisible rows are skipped with the same visibility rules
 * used by the engine's index scan, so the executor can be used both as a
 * standalone library entry point and from a SELECT main-row hook.
 */
public final class BitmapScanExecutor {
    private BitmapScanExecutor() {
        throw new AssertionError("No instances");
    }

    /**
     * Returns the ascending row ids encoded in {@code bitmap}.
     *
     * @param bitmap bitmap to expand, never null
     * @return ascending physical row indexes
     */
    public static int[] rowIds(CompressedBitmap bitmap) {
        return BitmapOperations.rowIds(bitmap);
    }

    /**
     * Boxed variant of {@link #rowIds(CompressedBitmap)} for engine callers.
     *
     * @param bitmap bitmap to expand, never null
     * @return ascending physical row indexes
     */
    public static List<Integer> rowIdList(CompressedBitmap bitmap) {
        return boxRowIds(rowIds(bitmap));
    }

    /**
     * Returns the ascending row ids encoded in a raw bitset.
     *
     * @param bits bitmap to expand, never null
     * @return ascending physical row indexes
     */
    public static int[] rowIds(BitSet bits) {
        return BitmapOperations.rowIds(bits);
    }

    /**
     * Boxed variant of {@link #rowIds(BitSet)} for engine callers.
     *
     * @param bits bitmap to expand, never null
     * @return ascending physical row indexes
     */
    public static List<Integer> rowIdList(BitSet bits) {
        return boxRowIds(rowIds(bits));
    }

    private static List<Integer> boxRowIds(int[] ids) {
        List<Integer> boxed = new ArrayList<>(ids.length);
        for (int id : ids) {
            boxed.add(id);
        }
        return boxed;
    }

    /**
     * Fetches the visible rows addressed by {@code bitmap}.
     *
     * @param table  table to read from, never null
     * @param bitmap bitmap whose set bits are physical row indexes, never null
     * @return matching reader-visible rows in ascending row-id order
     */
    public static List<Map<String, Object>> scan(Table table, CompressedBitmap bitmap) {
        Objects.requireNonNull(bitmap, "bitmap");
        return scan(table, rowIds(bitmap));
    }

    /**
     * Fetches the visible rows addressed by a raw bitset.
     *
     * @param table table to read from, never null
     * @param bits  bitmap whose set bits are physical row indexes, never null
     * @return matching reader-visible rows in ascending row-id order
     */
    public static List<Map<String, Object>> scan(Table table, BitSet bits) {
        Objects.requireNonNull(bits, "bits");
        return scan(table, rowIds(bits));
    }

    private static List<Map<String, Object>> scan(Table table, int[] ids) {
        Objects.requireNonNull(table, "table");
        int tableSize = table.getRawRowCount();
        List<Map<String, Object>> rows = new ArrayList<>(ids.length);
        for (int idx : ids) {
            if (idx < 0 || idx >= tableSize || !table.isRowVisibleToReader(idx)) {
                continue;
            }
            Map<String, Object> row = table.getVisibleRowForReader(idx);
            if (row != null) {
                rows.add(row);
            }
        }
        return rows;
    }
}
