package diesel.executor.vectorized;

import diesel.ConfigLoader;
import diesel.Table;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;

/**
 * Streams the rows visible to the current reader out of a {@link Table} into
 * fixed-size columnar {@link Batch} objects. Only one batch is materialized at
 * a time; visibility and tombstones are resolved through the public table API
 * under the table read lock.
 */
public final class VectorizedScan implements Iterator<Batch> {

    private final Table table;
    private final List<String> columnNames;
    private final int batchSize;
    private final int rawRowCount;
    private int cursor;

    public VectorizedScan(Table table) {
        this(table, ConfigLoader.getExecutorBatchSize());
    }

    public VectorizedScan(Table table, int batchSize) {
        this(table, table.getColumns(), batchSize);
    }

    public VectorizedScan(Table table, List<String> columnNames, int batchSize) {
        if (batchSize <= 0) {
            throw new IllegalArgumentException("Batch size must be positive: " + batchSize);
        }
        this.table = Objects.requireNonNull(table, "table");
        this.columnNames = List.copyOf(Objects.requireNonNull(columnNames, "columnNames"));
        this.batchSize = batchSize;
        this.rawRowCount = table.getRawRowCount();
    }

    public Table table() {
        return table;
    }

    public List<String> columnNames() {
        return columnNames;
    }

    public int batchSize() {
        return batchSize;
    }

    public int scannedRowCount() {
        return cursor;
    }

    @Override
    public boolean hasNext() {
        return cursor < rawRowCount;
    }

    @Override
    public Batch next() {
        if (!hasNext()) {
            throw new NoSuchElementException("Vectorized scan is exhausted");
        }
        return nextBatch();
    }

    /** Returns the next materialized batch (possibly partial). */
    public Batch nextBatch() {
        if (!hasNext()) {
            throw new NoSuchElementException("Vectorized scan is exhausted");
        }
        Batch batch = Batch.forTable(table, columnNames, batchSize);
        Batch target = batch;
        table.withReadLock(() -> {
            while (cursor < rawRowCount && !target.isFull()) {
                int row = cursor++;
                if (table.isRowVisibleToReader(row)) {
                    target.addRow(table.getVisibleRowForReader(row));
                }
            }
        });
        return batch;
    }
}
