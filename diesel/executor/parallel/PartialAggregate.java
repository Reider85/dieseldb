package diesel.executor.parallel;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Per-worker local aggregate state (prompt4 #133). Each range-scan worker owns
 * one instance and accumulates only the visible rows of its own range; the
 * resulting partials are merged by {@link AggregateMerger} in range order.
 */
public final class PartialAggregate {

    /** One aggregate output: function, raw row column, result key and type. */
    public record Spec(String function, String column, String resultKey, Class<?> columnType) {
        public String partialKey(int index) {
            return "__PA_" + index;
        }

        public String sumKey(int index) {
            return partialKey(index) + "_SUM";
        }

        public String countKey(int index) {
            return partialKey(index) + "_CNT";
        }
    }

    private static final class State {
        final Map<String, Object> partials = new LinkedHashMap<>();
        Map<String, Object> sampleRow;
    }

    private final List<Spec> specs;
    private final List<String> groupColumns;
    private final List<String> groupOutputs;
    private final boolean grouped;
    private final State root;
    private final Map<List<Object>, State> groups;

    public PartialAggregate(List<Spec> specs, List<String> groupColumns, List<String> groupOutputs) {
        this.specs = List.copyOf(specs);
        this.groupColumns = List.copyOf(groupColumns);
        this.groupOutputs = List.copyOf(groupOutputs);
        this.grouped = !groupColumns.isEmpty();
        this.root = new State();
        this.groups = grouped ? new LinkedHashMap<>() : Map.of();
    }

    /**
     * Accumulates one visible row. The row map is read only; workers never
     * mutate the table's live rows.
     */
    public void accumulate(Map<String, Object> row) {
        State state = grouped ? groups.computeIfAbsent(groupKey(row), ignored -> new State()) : root;
        if (state.sampleRow == null) {
            state.sampleRow = new LinkedHashMap<>(row);
        }
        for (int i = 0; i < specs.size(); i++) {
            accumulateSpec(state, specs.get(i), i, row);
        }
    }

    private List<Object> groupKey(Map<String, Object> row) {
        List<Object> key = new ArrayList<>(groupColumns.size());
        for (String column : groupColumns) {
            key.add(row.get(column));
        }
        return key;
    }

    private static void accumulateSpec(State state, Spec spec, int index, Map<String, Object> row) {
        Object value = spec.column() == null ? null : row.get(spec.column());
        switch (spec.function()) {
            case "COUNT" -> {
                long increment = spec.column() == null || value != null ? 1L : 0L;
                state.partials.merge(spec.partialKey(index), increment,
                        (left, right) -> (Long) left + (Long) right);
            }
            case "SUM" -> mergeSum(state, spec.sumKey(index), value);
            case "AVG" -> {
                mergeSum(state, spec.sumKey(index), value);
                state.partials.merge(spec.countKey(index),
                        value == null ? 0L : 1L, (left, right) -> (Long) left + (Long) right);
            }
            case "MIN", "MAX" -> mergeExtreme(state, spec.partialKey(index), spec.function(), value);
            default -> throw new IllegalArgumentException("Unsupported parallel aggregate: " + spec.function());
        }
    }

    private static void mergeSum(State state, String key, Object value) {
        if (!(value instanceof Number number)) {
            return;
        }
        state.partials.merge(key, decimal(number), (left, right) -> ((BigDecimal) left).add((BigDecimal) right));
    }

    private static void mergeExtreme(State state, String key, String function, Object value) {
        if (value == null) {
            return;
        }
        state.partials.merge(key, value, (left, right) -> {
            boolean takeRight = "MIN".equals(function)
                    ? compare(right, left) < 0 : compare(right, left) > 0;
            return takeRight ? right : left;
        });
    }

    static int compare(Object left, Object right) {
        if (left instanceof Number && right instanceof Number) {
            return decimal((Number) left).compareTo(decimal((Number) right));
        }
        @SuppressWarnings("unchecked")
        Comparable<Object> comparable = (Comparable<Object>) left;
        return comparable.compareTo(right);
    }

    static BigDecimal decimal(Number value) {
        if (value instanceof BigDecimal decimal) {
            return decimal;
        }
        if (value instanceof Integer || value instanceof Long
                || value instanceof Short || value instanceof Byte) {
            return BigDecimal.valueOf(value.longValue());
        }
        if (value instanceof Double d) {
            return new BigDecimal(d);
        }
        if (value instanceof Float f) {
            return new BigDecimal(f.doubleValue());
        }
        return new BigDecimal(value.toString());
    }

    public List<Spec> specs() {
        return specs;
    }

    public List<String> groupColumns() {
        return groupColumns;
    }

    public List<String> groupOutputs() {
        return groupOutputs;
    }

    public boolean grouped() {
        return grouped;
    }

    public Map<String, Object> ungroupedPartials() {
        return root.partials;
    }

    public Map<List<Object>, Map<String, Object>> groupedPartials() {
        Map<List<Object>, Map<String, Object>> result = new LinkedHashMap<>();
        groups.forEach((key, state) -> result.put(key, state.partials));
        return result;
    }

    public Map<List<Object>, Map<String, Object>> samples() {
        Map<List<Object>, Map<String, Object>> result = new LinkedHashMap<>();
        groups.forEach((key, state) -> result.put(key, state.sampleRow));
        return result;
    }

    public Map<String, Object> ungroupedSample() {
        return root.sampleRow;
    }
}
