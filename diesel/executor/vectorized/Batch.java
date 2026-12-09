package diesel.executor.vectorized;

import diesel.ConfigLoader;
import diesel.Table;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * A batch of rows stored as an array of columns (array-of-columns) rather than
 * a list of rows. Each column owns one contiguous primitive/reference array of
 * {@link #capacity()} slots, so scans can fill and read many values without
 * per-row wrapper objects.
 */
public final class Batch {

    public static final int DEFAULT_BATCH_SIZE = ConfigLoader.DEFAULT_EXECUTOR_BATCH_SIZE;

    private final int capacity;
    private final LinkedHashMap<String, Column> columns = new LinkedHashMap<>();
    private int rowCount;

    public Batch(int capacity, List<String> names, Map<String, Class<?>> types) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("Batch capacity must be positive: " + capacity);
        }
        this.capacity = capacity;
        if (names != null) {
            for (String name : names) {
                columns.put(name, createColumn(name, findType(types, name), capacity));
            }
        }
    }

    public static Batch forTable(Table table) {
        return forTable(table, ConfigLoader.getExecutorBatchSize());
    }

    public static Batch forTable(Table table, int capacity) {
        return forTable(table, table.getColumns(), capacity);
    }

    public static Batch forTable(Table table, List<String> names, int capacity) {
        return new Batch(capacity, names, table.getColumnTypes());
    }

    private static Class<?> findType(Map<String, Class<?>> types, String name) {
        if (types == null) {
            return null;
        }
        Class<?> type = types.get(name);
        if (type != null) {
            return type;
        }
        for (Map.Entry<String, Class<?>> entry : types.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(name)) {
                return entry.getValue();
            }
        }
        return null;
    }

    private static Column createColumn(String name, Class<?> type, int capacity) {
        if (type == null || type == String.class || type == CharSequence.class) {
            return new StringColumn(name, capacity);
        }
        if (type == int.class || type == Integer.class || type == short.class
                || type == Short.class || type == byte.class || type == Byte.class) {
            return new IntColumn(name, capacity);
        }
        if (type == long.class || type == Long.class) {
            return new LongColumn(name, capacity);
        }
        if (type == double.class || type == Double.class || type == float.class || type == Float.class) {
            return new DoubleColumn(name, capacity);
        }
        throw new IllegalArgumentException("Unsupported vectorized column type: " + type.getName());
    }

    public boolean addRow(Map<String, Object> row) {
        if (isFull()) {
            return false;
        }
        for (Map.Entry<String, Column> entry : columns.entrySet()) {
            String name = entry.getKey();
            Object value = row.get(name);
            if (value == null && !row.containsKey(name)) {
                for (Map.Entry<String, Object> candidate : row.entrySet()) {
                    if (candidate.getKey().equalsIgnoreCase(name)) {
                        value = candidate.getValue();
                        break;
                    }
                }
            }
            entry.getValue().append(value);
        }
        rowCount++;
        return true;
    }

    public int rowCount() {
        return rowCount;
    }

    public int capacity() {
        return capacity;
    }

    public boolean isFull() {
        return rowCount == capacity;
    }

    public boolean isEmpty() {
        return rowCount == 0;
    }

    public void reset() {
        for (Column column : columns.values()) {
            column.reset();
        }
        rowCount = 0;
    }

    public List<String> columnNames() {
        return List.copyOf(columns.keySet());
    }

    public Column column(String name) {
        Column column = columns.get(name);
        if (column != null) {
            return column;
        }
        for (Map.Entry<String, Column> entry : columns.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(name)) {
                return entry.getValue();
            }
        }
        throw new IllegalArgumentException("Unknown column: " + name);
    }

    public IntColumn intColumn(String name) {
        return checked(name, IntColumn.class);
    }

    public LongColumn longColumn(String name) {
        return checked(name, LongColumn.class);
    }

    public DoubleColumn doubleColumn(String name) {
        return checked(name, DoubleColumn.class);
    }

    public StringColumn stringColumn(String name) {
        return checked(name, StringColumn.class);
    }

    private <T extends Column> T checked(String name, Class<T> expected) {
        Column column = column(name);
        if (!expected.isInstance(column)) {
            throw new IllegalArgumentException("Column " + name + " is " + column.getClass().getSimpleName()
                    + ", not " + expected.getSimpleName());
        }
        return expected.cast(column);
    }

    public Object backingArray(String name) {
        return column(name).backingArray();
    }

    /** Materializes the columnar data back into row maps for verification/interop. */
    public List<Map<String, Object>> toRows() {
        List<Map<String, Object>> rows = new ArrayList<>(rowCount);
        for (int row = 0; row < rowCount; row++) {
            Map<String, Object> values = new LinkedHashMap<>();
            for (Map.Entry<String, Column> entry : columns.entrySet()) {
                values.put(entry.getKey(), entry.getValue().getObject(row));
            }
            rows.add(values);
        }
        return rows;
    }
}
