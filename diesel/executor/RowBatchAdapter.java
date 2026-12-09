package diesel.executor;

import diesel.executor.vectorized.Batch;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Interop bridge between the columnar batch operators and the legacy
 * row-at-a-time pipeline. Only the public {@link Batch} API is used, so this
 * class can live outside {@code diesel.executor.vectorized}.
 */
public final class RowBatchAdapter {

    private RowBatchAdapter() {
    }

    /** Converts a batch into row maps (nulls preserved). */
    public static List<Map<String, Object>> toRows(Batch batch) {
        return batch.toRows();
    }

    /** Converts all rows into one batch; the capacity must hold every row. */
    public static Batch toBatch(List<Map<String, Object>> rows, List<String> names,
                                Map<String, Class<?>> types, int capacity) {
        Objects.requireNonNull(rows, "rows");
        if (capacity < Math.max(1, rows.size())) {
            throw new IllegalArgumentException("Batch capacity must hold every row: " + rows.size());
        }
        Batch batch = new Batch(capacity, names, types);
        for (Map<String, Object> row : rows) {
            if (!batch.addRow(row)) {
                throw new IllegalStateException("Batch has no room for row " + batch.rowCount());
            }
        }
        return batch;
    }

    /** Converts rows into fixed-size batches; the last batch may be partial. */
    public static List<Batch> toBatches(List<Map<String, Object>> rows, List<String> names,
                                       Map<String, Class<?>> types, int batchSize) {
        Objects.requireNonNull(rows, "rows");
        if (batchSize <= 0) {
            throw new IllegalArgumentException("Batch size must be positive: " + batchSize);
        }
        List<Batch> batches = new ArrayList<>((rows.size() + batchSize - 1) / batchSize);
        for (int from = 0; from < rows.size(); from += batchSize) {
            int to = Math.min(from + batchSize, rows.size());
            batches.add(toBatch(rows.subList(from, to), names, types, batchSize));
        }
        return batches;
    }
}
