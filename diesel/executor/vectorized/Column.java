package diesel.executor.vectorized;

import java.util.Arrays;
import java.util.Objects;

/**
 * One column of a {@link Batch}: a contiguous, fixed-capacity array plus a
 * null bitmap. Rows are appended in order; {@link #reset()} makes the column
 * reusable without reallocating its backing array.
 */
public abstract class Column {

    protected final String name;
    protected final int capacity;
    protected final boolean[] nulls;
    protected int size;

    protected Column(String name, int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("Column capacity must be positive: " + capacity);
        }
        this.name = Objects.requireNonNull(name, "name");
        this.capacity = capacity;
        this.nulls = new boolean[capacity];
    }

    public String name() {
        return name;
    }

    public int capacity() {
        return capacity;
    }

    public int size() {
        return size;
    }

    public boolean isFull() {
        return size == capacity;
    }

    public boolean isNull(int row) {
        checkIndex(row);
        return nulls[row];
    }

    public final void append(Object value) {
        if (isFull()) {
            throw new IllegalStateException("Column " + name + " is full (" + capacity + " rows)");
        }
        if (value == null) {
            nulls[size] = true;
        } else {
            nulls[size] = false;
            appendNonNull(value);
        }
        size++;
    }

    public final void reset() {
        size = 0;
        Arrays.fill(nulls, false);
    }

    protected final void checkIndex(int row) {
        if (row < 0 || row >= size) {
            throw new IndexOutOfBoundsException("Row " + row + " outside column " + name + " of size " + size);
        }
    }

    protected abstract void appendNonNull(Object value);

    public abstract Object getObject(int row);

    public abstract Class<?> type();

    /** The actual storage array, exposed so layout can be inspected by tests. */
    public abstract Object backingArray();
}
