package diesel.optimizer;

import java.util.List;

public final class BitmapScanPath extends AccessPath {
    public static final double STARTUP_COST = 50.0;

    public BitmapScanPath(String table, List<String> columns, long matchingRows, long totalRows,
                          double pages, double indexPages, double seqPageCost, double randomPageCost,
                          double cpuTupleCost) {
        super(Type.BITMAP_SCAN, table, columns, matchingRows,
                STARTUP_COST + indexPages * seqPageCost + bitmapPages(matchingRows, totalRows, pages) * randomPageCost,
                matchingRows * cpuTupleCost);
    }

    private static double bitmapPages(long matchingRows, long totalRows, double pages) {
        if (totalRows <= 0 || matchingRows <= 0) {
            return 0;
        }
        return Math.min(pages, Math.ceil((double) matchingRows / totalRows * pages));
    }
}
