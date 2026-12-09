package diesel.executor.vectorized;

/** Contiguous {@code long[]} column. */
public final class LongColumn extends Column {

    private final long[] values;

    public LongColumn(String name, int capacity) {
        super(name, capacity);
        this.values = new long[capacity];
    }

    @Override
    protected void appendNonNull(Object value) {
        values[size] = toLong(value);
    }

    public long get(int row) {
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
        return long.class;
    }

    @Override
    public Object backingArray() {
        return values;
    }

    public long[] values() {
        return values;
    }

    private static long toLong(Object value) {
        if (value instanceof Number number) {
            return number.longValue();
        }
        if (value instanceof CharSequence text) {
            return Long.parseLong(text.toString().trim());
        }
        if (value instanceof Boolean bool) {
            return bool ? 1L : 0L;
        }
        throw new IllegalArgumentException("Cannot store " + value.getClass().getName() + " in a LongColumn");
    }
}
