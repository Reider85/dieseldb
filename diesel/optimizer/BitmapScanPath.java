package diesel.optimizer;

import java.util.List;

/**
 * Bitmap scan access path. The original page-based constructor is kept for
 * compatibility; Prompt4 #137 adds a cost-based constructor that also records
 * optional B-tree lookup columns for a combined bitmap + B-tree plan.
 */
public final class BitmapScanPath extends AccessPath {
    public static final double STARTUP_COST = 50.0;

    private final List<String> lookupColumns;

    public BitmapScanPath(String table, List<String> columns, long matchingRows, long totalRows,
                          double pages, double indexPages, double seqPageCost, double randomPageCost,
                          double cpuTupleCost) {
        this(table, columns, List.of(), matchingRows,
                STARTUP_COST + indexPages * seqPageCost + bitmapPages(matchingRows, totalRows, pages) * randomPageCost,
                matchingRows * cpuTupleCost);
    }

    /**
     * Cost-based constructor used by the CBO. {@code columns} holds the bitmap
     * columns (the driving scan); {@code lookupColumns} holds B-tree columns
     * whose row sets are intersected with the bitmap result.
     */
    public BitmapScanPath(String table, List<String> columns, List<String> lookupColumns,
                          long matchingRows, double ioCost, double cpuCost) {
        super(Type.BITMAP_SCAN, table, columns, matchingRows, ioCost, cpuCost);
        this.lookupColumns = List.copyOf(lookupColumns);
    }

    public List<String> getLookupColumns() {
        return lookupColumns;
    }

    @Override
    public String describe() {
        if (lookupColumns.isEmpty()) {
            return super.describe();
        }
        return "BITMAP_SCAN" + describe(getColumns()) + " + INDEX_SCAN" + describe(lookupColumns);
    }

    private static String describe(List<String> columns) {
        return columns.isEmpty() ? "" : " (" + String.join(", ", columns) + ")";
    }

    private static double bitmapPages(long matchingRows, long totalRows, double pages) {
        if (totalRows <= 0 || matchingRows <= 0) {
            return 0;
        }
        return Math.min(pages, Math.ceil((double) matchingRows / totalRows * pages));
    }
}
