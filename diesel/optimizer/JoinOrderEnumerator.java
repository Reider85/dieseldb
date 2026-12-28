package diesel.optimizer;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class JoinOrderEnumerator {
    public static final int MAX_TABLES = 8;

    public record JoinEdge(String left, String right) {}

    private final JoinCostModel costModel;

    public JoinOrderEnumerator(JoinCostModel costModel) {
        this.costModel = Objects.requireNonNull(costModel, "JoinCostModel must not be null");
    }

    public static JoinOrderEnumerator fromConfig() {
        return new JoinOrderEnumerator(JoinCostModel.fromConfig());
    }

    private record RowCounts(long firstRows, long[] rows) {}

    public List<String> enumerate(String firstTable, List<String> tables, Map<String, Long> rowCounts,
                                  Map<String, Long> distinctCounts, List<JoinEdge> edges) {
        List<String> result = new ArrayList<>(tables);
        int count = tables.size();
        if (count == 0 || count + 1 > MAX_TABLES) {
            return result;
        }
        if (firstTable == null || rowCounts == null || distinctCounts == null) {
            return result;
        }

        RowCounts counts = rowCounts(firstTable, tables, rowCounts);
        int limit = 1 << count;
        double[] best = new double[limit];
        int[] last = new int[limit];
        int[] previous = new int[limit];
        java.util.Arrays.fill(best, Double.POSITIVE_INFINITY);
        java.util.Arrays.fill(last, -1);
        java.util.Arrays.fill(previous, -1);
        best[0] = 0;

        relaxTransitions(new RelaxContext(tables, distinctCounts, edges, firstTable, counts,
                best, last, previous), limit);

        int full = limit - 1;
        if (best[full] == Double.POSITIVE_INFINITY) {
            return result;
        }
        return reconstructOrder(tables, last, previous, full);
    }

    private RowCounts rowCounts(String firstTable, List<String> tables, Map<String, Long> counts) {
        long firstRows = Math.max(0, counts.getOrDefault(firstTable, 0L));
        long[] rows = new long[tables.size()];
        for (int i = 0; i < tables.size(); i++) {
            rows[i] = Math.max(0, counts.getOrDefault(tables.get(i), 0L));
        }
        return new RowCounts(firstRows, rows);
    }

    private record RelaxContext(List<String> tables, Map<String, Long> distinctCounts,
                                List<JoinEdge> edges, String firstTable, RowCounts counts,
                                double[] best, int[] last, int[] previous) {
    }

    private void relaxTransitions(RelaxContext ctx, int limit) {
        for (int mask = 0; mask < limit; mask++) {
            if (ctx.best()[mask] == Double.POSITIVE_INFINITY) {
                continue;
            }
            int lastIndex = ctx.last()[mask];
            String currentTable = lastIndex < 0 ? ctx.firstTable() : ctx.tables().get(lastIndex);
            long currentRows = lastIndex < 0 ? ctx.counts().firstRows() : ctx.counts().rows()[lastIndex];
            relaxCandidates(ctx, mask, currentTable, currentRows);
        }
    }

    private void relaxCandidates(RelaxContext ctx, int mask, String currentTable, long currentRows) {
        for (int candidate = 0; candidate < ctx.tables().size(); candidate++) {
            int bit = 1 << candidate;
            if ((mask & bit) != 0
                    || !connected(ctx.edges(), currentTable, ctx.tables().get(candidate), mask,
                            ctx.tables(), ctx.firstTable())) {
                continue;
            }
            long distinct = Math.max(ctx.distinctCounts().getOrDefault(currentTable, 0L),
                    ctx.distinctCounts().getOrDefault(ctx.tables().get(candidate), 0L));
            long joinRows = costModel.estimateJoinRows(currentRows, ctx.counts().rows()[candidate],
                    distinct, distinct);
            double stepCost = costModel.hashJoinCost(currentRows, ctx.counts().rows()[candidate])
                    + joinRows * costModel.estimator().getCpuTupleCost();
            int nextMask = mask | bit;
            double nextCost = ctx.best()[mask] + stepCost;
            if (nextCost < ctx.best()[nextMask]) {
                ctx.best()[nextMask] = nextCost;
                ctx.last()[nextMask] = candidate;
                ctx.previous()[nextMask] = mask;
            }
        }
    }

    private List<String> reconstructOrder(List<String> tables, int[] last, int[] previous, int full) {
        List<String> ordered = new ArrayList<>(tables.size());
        int index = full;
        while (index > 0) {
            ordered.add(tables.get(last[index]));
            index = previous[index];
        }
        java.util.Collections.reverse(ordered);
        return ordered;
    }

    private boolean connected(List<JoinEdge> edges, String currentTable, String candidate,
                              int mask, List<String> tables, String firstTable) {
        if (edges == null || edges.isEmpty()) {
            return true;
        }
        if (connectedTo(edges, firstTable, candidate)
                || connectedTo(edges, currentTable, candidate)) {
            return true;
        }
        for (int i = 0; i < tables.size(); i++) {
            if ((mask & (1 << i)) != 0 && connectedTo(edges, tables.get(i), candidate)) {
                return true;
            }
        }
        return false;
    }

    private boolean connectedTo(List<JoinEdge> edges, String leftTable, String candidate) {
        for (JoinEdge edge : edges) {
            boolean endpointLeft = same(edge.left(), leftTable) || same(edge.right(), leftTable);
            boolean endpointCandidate = same(edge.left(), candidate) || same(edge.right(), candidate);
            if (endpointLeft && endpointCandidate) {
                return true;
            }
        }
        return false;
    }

    private boolean same(String left, String right) {
        return left != null && right != null && left.equalsIgnoreCase(right);
    }
}
