package diesel.executor.vectorized;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Selects a subset of columns and appends named computed expression columns. */
public final class VectorizedProject {

    private final List<String> columns;
    private final Map<String, VectorizedExpression> computed;

    /** An empty column list means "all input columns". */
    public VectorizedProject(List<String> columns) {
        this(columns, Map.of());
    }

    public VectorizedProject(List<String> columns, Map<String, VectorizedExpression> computed) {
        this.columns = columns == null ? List.of() : List.copyOf(columns);
        this.computed = new LinkedHashMap<>(Objects.requireNonNull(computed, "computed"));
    }

    public List<String> columns() {
        return columns;
    }

    public Batch apply(Batch input) {
        Batch output = VectorizedFilter.newBatch(outputNames(input), outputTypes(input), input.capacity());
        applyInto(input, output);
        return output;
    }

    public int applyInto(Batch input, Batch output) {
        Map<String, Column> values = new LinkedHashMap<>();
        for (String name : names(input)) {
            values.put(name, input.column(name));
        }
        Map<String, Column> expressions = new LinkedHashMap<>();
        for (Map.Entry<String, VectorizedExpression> entry : computed.entrySet()) {
            expressions.put(entry.getKey(), entry.getValue().evaluate(input));
        }

        output.reset();
        int size = input.rowCount();
        for (int row = 0; row < size; row++) {
            Map<String, Object> projected = new LinkedHashMap<>();
            for (Map.Entry<String, Column> entry : values.entrySet()) {
                projected.put(entry.getKey(), entry.getValue().getObject(row));
            }
            for (Map.Entry<String, Column> entry : expressions.entrySet()) {
                projected.put(entry.getKey(), entry.getValue().getObject(row));
            }
            if (!output.addRow(projected)) {
                throw new IllegalStateException("Projected batch has no room for row " + row);
            }
        }
        return size;
    }

    private List<String> names(Batch input) {
        if (columns.isEmpty()) {
            return input.columnNames();
        }
        List<String> names = new ArrayList<>(columns.size());
        for (String name : columns) {
            names.add(input.column(name).name());
        }
        return names;
    }

    private List<String> outputNames(Batch input) {
        List<String> names = new ArrayList<>(names(input));
        names.addAll(computed.keySet());
        return names;
    }

    private Map<String, Class<?>> outputTypes(Batch input) {
        Map<String, Class<?>> types = VectorizedFilter.types(input);
        Map<String, Column> evaluated = expressionsForTypes(input);
        for (String name : computed.keySet()) {
            types.put(name, evaluated.get(name).type());
        }
        return types;
    }

    private Map<String, Column> expressionsForTypes(Batch input) {
        Map<String, Column> evaluated = new LinkedHashMap<>();
        for (Map.Entry<String, VectorizedExpression> entry : computed.entrySet()) {
            evaluated.put(entry.getKey(), entry.getValue().evaluate(input));
        }
        return evaluated;
    }
}
