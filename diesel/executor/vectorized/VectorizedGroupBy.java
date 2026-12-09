package diesel.executor.vectorized;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Hash-based GROUP BY over a stream of columnar batches. Rows are grouped by
 * the raw values of the grouping columns (nulls included, {@code List.equals}
 * semantics, the same rule the row-based engine uses) and each group's
 * aggregates are accumulated incrementally, so no per-group value list is kept.
 */
public final class VectorizedGroupBy {

    private final List<String> groupColumns;
    private final List<VectorizedAggregate.Spec> specs;

    public VectorizedGroupBy(List<String> groupColumns, List<VectorizedAggregate.Spec> specs) {
        if (groupColumns == null || groupColumns.isEmpty()) {
            throw new IllegalArgumentException("At least one group column is required");
        }
        if (specs == null || specs.isEmpty()) {
            throw new IllegalArgumentException("At least one aggregate spec is required");
        }
        this.groupColumns = List.copyOf(groupColumns);
        this.specs = List.copyOf(specs);
    }

    public List<String> groupColumns() {
        return groupColumns;
    }

    public List<VectorizedAggregate.Spec> specs() {
        return specs;
    }

    public Batch apply(Iterator<Batch> batches) {
        Map<List<Object>, GroupState> groups = new LinkedHashMap<>();
        Map<String, Class<?>> inputTypes = null;
        while (batches.hasNext()) {
            Batch batch = batches.next();
            if (inputTypes == null && !batch.isEmpty()) {
                inputTypes = VectorizedFilter.types(batch);
            }
            for (int row = 0; row < batch.rowCount(); row++) {
                List<Object> key = new ArrayList<>(groupColumns.size());
                for (String column : groupColumns) {
                    key.add(batch.column(column).getObject(row));
                }
                groups.computeIfAbsent(key, ignored -> new GroupState(specs))
                        .consume(batch, row);
            }
        }

        List<String> names = new ArrayList<>(groupColumns);
        Map<String, Class<?>> types = new LinkedHashMap<>();
        for (String column : groupColumns) {
            Class<?> type = inputTypes == null ? null : inputTypes.get(column);
            types.put(column, type == null ? String.class : type);
        }
        for (int i = 0; i < specs.size(); i++) {
            VectorizedAggregate.Spec spec = specs.get(i);
            names.add(spec.alias);
            Class<?> aggregateType = double.class;
            for (GroupState state : groups.values()) {
                aggregateType = state.accumulators[i].resultType();
                break;
            }
            types.put(spec.alias, aggregateType);
        }

        Batch result = new Batch(Math.max(1, groups.size()), names, types);
        for (Map.Entry<List<Object>, GroupState> entry : groups.entrySet()) {
            Map<String, Object> row = new LinkedHashMap<>();
            for (int i = 0; i < groupColumns.size(); i++) {
                row.put(groupColumns.get(i), entry.getKey().get(i));
            }
            for (int i = 0; i < specs.size(); i++) {
                row.put(specs.get(i).alias, entry.getValue().accumulators[i].result());
            }
            if (!result.addRow(row)) {
                throw new IllegalStateException("Group-by result batch has no room for another group");
            }
        }
        return result;
    }

    private static final class GroupState {

        private final VectorizedAggregate.Accumulator[] accumulators;

        private GroupState(List<VectorizedAggregate.Spec> specs) {
            accumulators = VectorizedAggregate.newAccumulators(specs);
        }

        private void consume(Batch batch, int row) {
            for (VectorizedAggregate.Accumulator accumulator : accumulators) {
                accumulator.consumeRow(batch, row);
            }
        }
    }
}
