package diesel.executor.vectorized;

/** Contiguous {@code int[]} column. */
public final class IntColumn extends Column {

    private final int[] values;

    public IntColumn(String name, int capacity) {
        super(name, capacity);
        this.values = new int[capacity];
    }

    @Override
    protected void appendNonNull(Object value) {
        values[size] = toInt(value);
    }

    public int get(int row) {
        checkIndex(row);
        return values[row];
    }

    @Override
    public Object getObject(int row) {
        checkIndex(row);
        return isNull(row) ? null : values[row];
    }

    @Override
    public Class<?> type() {
        return int.class;
    }

    @Override
    public Object backingArray() {
        return values;
    }

    public int[] values() {
        return values;
    }

    private static int toInt(Object value) {
        if (value instanceof Number number) {
            return number.intValue();
        }
        if (value instanceof CharSequence text) {
            return Integer.parseInt(text.toString().trim());
        }
        if (value instanceof Boolean bool) {
            return bool ? 1 : 0;
        }
        throw new IllegalArgumentException("Cannot store " + value.getClass().getName() + " in an IntColumn");
    }
}
