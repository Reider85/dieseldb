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

        relaxTransitions(tables, distinctCounts, edges, firstTable, counts, limit, best, last, previous);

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

    private void relaxTransitions(List<String> tables, Map<String, Long> distinctCounts,
                                  List<JoinEdge> edges, String firstTable, RowCounts counts,
                                  int limit, double[] best, int[] last, int[] previous) {
        for (int mask = 0; mask < limit; mask++) {
            if (best[mask] == Double.POSITIVE_INFINITY) {
                continue;
            }
            int lastIndex = last[mask];
            String currentTable = lastIndex < 0 ? firstTable : tables.get(lastIndex);
            long currentRows = lastIndex < 0 ? counts.firstRows() : counts.rows()[lastIndex];
            relaxCandidates(mask, tables, distinctCounts, edges, firstTable, counts,
                    currentTable, currentRows, best, last, previous);
        }
    }

    private void relaxCandidates(int mask, List<String> tables, Map<String, Long> distinctCounts,
                                 List<JoinEdge> edges, String firstTable, RowCounts counts,
                                 String currentTable, long currentRows,
                                 double[] best, int[] last, int[] previous) {
        for (int candidate = 0; candidate < tables.size(); candidate++) {
            int bit = 1 << candidate;
            if ((mask & bit) != 0
                    || !connected(edges, currentTable, tables.get(candidate), mask, tables, firstTable)) {
                continue;
            }
            long distinct = Math.max(distinctCounts.getOrDefault(currentTable, 0L),
                    distinctCounts.getOrDefault(tables.get(candidate), 0L));
            long joinRows = costModel.estimateJoinRows(currentRows, counts.rows()[candidate], distinct, distinct);
            double stepCost = costModel.hashJoinCost(currentRows, counts.rows()[candidate])
                    + joinRows * costModel.estimator().getCpuTupleCost();
            int nextMask = mask | bit;
            double nextCost = best[mask] + stepCost;
            if (nextCost < best[nextMask]) {
                best[nextMask] = nextCost;
                last[nextMask] = candidate;
                previous[nextMask] = mask;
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
