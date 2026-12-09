package diesel.executor.vectorized;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Applies a {@link VectorizedExpression} predicate to a batch, compacting the survivors. */
public final class VectorizedFilter {

    private final VectorizedExpression predicate;

    public VectorizedFilter(VectorizedExpression predicate) {
        this.predicate = Objects.requireNonNull(predicate, "predicate");
    }

    public VectorizedExpression predicate() {
        return predicate;
    }

    public Batch apply(Batch input) {
        Batch output = newBatch(input.columnNames(), types(input), input.capacity());
        applyInto(input, output);
        return output;
    }

    public int applyInto(Batch input, Batch output) {
        boolean[] matches = predicate.evaluateMask(input);
        output.reset();
        int kept = 0;
        for (int row = 0; row < input.rowCount(); row++) {
            if (!matches[row]) {
                continue;
            }
            if (!output.addRow(BatchRows.of(input, row))) {
                throw new IllegalStateException("Filtered batch has no room for row " + row);
            }
            kept++;
        }
        return kept;
    }

    /** Lazily applies the predicate to every batch of an input iterator. */
    public Iterator<Batch> applyAll(Iterator<Batch> input) {
        Objects.requireNonNull(input, "input");
        return new Iterator<>() {
            @Override
            public boolean hasNext() {
                return input.hasNext();
            }

            @Override
            public Batch next() {
                return apply(input.next());
            }
        };
    }

    static Batch newBatch(List<String> names, Map<String, Class<?>> types, int capacity) {
        return new Batch(capacity, names, types);
    }

    static Map<String, Class<?>> types(Batch batch) {
        Map<String, Class<?>> types = new LinkedHashMap<>();
        for (String name : batch.columnNames()) {
            types.put(name, batch.column(name).type());
        }
        return types;
    }
}
