package diesel.executor.vectorized;

/** Contiguous {@code double[]} column. */
public final class DoubleColumn extends Column {

    private final double[] values;

    public DoubleColumn(String name, int capacity) {
        super(name, capacity);
        this.values = new double[capacity];
    }

    @Override
    protected void appendNonNull(Object value) {
        values[size] = toDouble(value);
    }

    public double get(int row) {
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
        return double.class;
    }

    @Override
    public Object backingArray() {
        return values;
    }

    public double[] values() {
        return values;
    }

    private static double toDouble(Object value) {
        if (value instanceof Number number) {
            return number.doubleValue();
        }
        if (value instanceof CharSequence text) {
            return Double.parseDouble(text.toString().trim());
        }
        if (value instanceof Boolean bool) {
            return bool ? 1.0d : 0.0d;
        }
        throw new IllegalArgumentException("Cannot store " + value.getClass().getName() + " in a DoubleColumn");
    }
}
