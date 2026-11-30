package diesel.window;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class WindowSpec {
    private final String functionName;
    private final int argument;
    private final String valueColumn;
    private final int offset;
    private final Object defaultValue;
    private final List<String> partitionColumns;
    private final Comparator<Map<String, Object>> orderComparator;
    private final String alias;
    private final String canonicalKey;

    public WindowSpec(String functionName, int argument, String valueColumn, int offset, Object defaultValue,
                      List<String> partitionColumns, Comparator<Map<String, Object>> orderComparator,
                      String alias, String canonicalKey) {
        this.functionName = Objects.requireNonNull(functionName, "functionName must not be null").toUpperCase();
        this.argument = argument;
        this.valueColumn = valueColumn;
        this.offset = offset;
        this.defaultValue = defaultValue;
        this.partitionColumns = List.copyOf(partitionColumns);
        this.orderComparator = Objects.requireNonNull(orderComparator, "orderComparator must not be null");
        this.alias = alias;
        this.canonicalKey = canonicalKey;
    }

    public String functionName() {
        return functionName;
    }

    public int argument() {
        return argument;
    }

    public String valueColumn() {
        return valueColumn;
    }

    public int offset() {
        return offset;
    }

    public Object defaultValue() {
        return defaultValue;
    }

    public List<String> partitionColumns() {
        return partitionColumns;
    }

    public Comparator<Map<String, Object>> orderComparator() {
        return orderComparator;
    }

    public String alias() {
        return alias;
    }

    public String canonicalKey() {
        return canonicalKey;
    }

    public String outputKey() {
        return alias != null ? alias : canonicalKey != null ? canonicalKey : functionName + "() OVER ()";
    }
}
