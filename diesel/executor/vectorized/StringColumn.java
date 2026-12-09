package diesel.executor.vectorized;

/** Contiguous {@code String[]} column. */
public final class StringColumn extends Column {

    private final String[] values;

    public StringColumn(String name, int capacity) {
        super(name, capacity);
        this.values = new String[capacity];
    }

    @Override
    protected void appendNonNull(Object value) {
        values[size] = value instanceof CharSequence text ? text.toString() : String.valueOf(value);
    }

    public String get(int row) {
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
        return String.class;
    }

    @Override
    public Object backingArray() {
        return values;
    }

    public String[] values() {
        return values;
    }
}
