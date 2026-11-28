package diesel.optimizer;

import java.util.List;

public abstract class AccessPath {
    public enum Type {
        SEQ_SCAN,
        INDEX_SCAN,
        INDEX_ONLY_SCAN,
        BITMAP_SCAN
    }

    private final Type type;
    private final String table;
    private final List<String> columns;
    private final long estimatedRows;
    private final double ioCost;
    private final double cpuCost;

    protected AccessPath(Type type, String table, List<String> columns, long estimatedRows,
                         double ioCost, double cpuCost) {
        this.type = type;
        this.table = table;
        this.columns = List.copyOf(columns);
        this.estimatedRows = estimatedRows;
        this.ioCost = ioCost;
        this.cpuCost = cpuCost;
    }

    public Type getType() {
        return type;
    }

    public String getTable() {
        return table;
    }

    public List<String> getColumns() {
        return columns;
    }

    public long getEstimatedRows() {
        return estimatedRows;
    }

    public double getIoCost() {
        return ioCost;
    }

    public double getCpuCost() {
        return cpuCost;
    }

    public double getTotalCost() {
        return ioCost + cpuCost;
    }

    public boolean isIndexOnly() {
        return type == Type.INDEX_ONLY_SCAN;
    }

    public String describe() {
        return switch (type) {
            case SEQ_SCAN -> "SEQ_SCAN";
            case INDEX_SCAN -> "INDEX_SCAN" + describeColumns();
            case INDEX_ONLY_SCAN -> "INDEX_ONLY_SCAN" + describeColumns();
            case BITMAP_SCAN -> "BITMAP_SCAN" + describeColumns();
        };
    }

    private String describeColumns() {
        return columns.isEmpty() ? "" : " (" + String.join(", ", columns) + ")";
    }

    @Override
    public String toString() {
        return describe() + " [cost=" + getTotalCost() + ", rows=" + estimatedRows + "]";
    }
}
