package diesel.optimizer;

import java.util.List;

public final class SeqScanPath extends AccessPath {
    public SeqScanPath(String table, long totalRows, double pages, double seqPageCost, double cpuTupleCost) {
        super(Type.SEQ_SCAN, table, List.of(), totalRows, pages * seqPageCost, totalRows * cpuTupleCost);
    }
}
