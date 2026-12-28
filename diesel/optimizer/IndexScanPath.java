package diesel.optimizer;

import java.util.List;

public final class IndexScanPath extends AccessPath {
    private final String indexColumn;
    private final boolean indexOnly;

    /** Parameter object grouping index scan cost inputs. */
    public record Spec(String table, String indexColumn, boolean indexOnly, long matchingRows,
                       double indexPages, double randomPageCost, double seqPageCost,
                       double cpuTupleCost) {
    }

    public IndexScanPath(Spec spec) {
        super(spec.indexOnly() ? Type.INDEX_ONLY_SCAN : Type.INDEX_SCAN, spec.table(),
                List.of(spec.indexColumn()), spec.matchingRows(),
                spec.indexOnly() ? spec.indexPages() * spec.seqPageCost()
                        : spec.matchingRows() * spec.randomPageCost(),
                spec.matchingRows() * spec.cpuTupleCost());
        this.indexColumn = spec.indexColumn();
        this.indexOnly = spec.indexOnly();
    }

    public String getIndexColumn() {
        return indexColumn;
    }

    public boolean isIndexOnly() {
        return indexOnly;
    }
}
