package diesel.optimizer;

import java.util.List;

public final class IndexScanPath extends AccessPath {
    private final String indexColumn;
    private final boolean indexOnly;

    public IndexScanPath(String table, String indexColumn, boolean indexOnly, long matchingRows,
                         double indexPages, double randomPageCost, double seqPageCost, double cpuTupleCost) {
        super(indexOnly ? Type.INDEX_ONLY_SCAN : Type.INDEX_SCAN, table, List.of(indexColumn), matchingRows,
                indexOnly ? indexPages * seqPageCost : matchingRows * randomPageCost,
                matchingRows * cpuTupleCost);
        this.indexColumn = indexColumn;
        this.indexOnly = indexOnly;
    }

    public String getIndexColumn() {
        return indexColumn;
    }

    public boolean isIndexOnly() {
        return indexOnly;
    }
}
