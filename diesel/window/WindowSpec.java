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
    private final List<String> orderColumns;
    private final List<Boolean> ascending;
    private final Comparator<Map<String, Object>> orderComparator;
    private final WindowFrameSpec frame;
    private final String alias;
    private final String canonicalKey;

    public WindowSpec(String functionName, int argument, String valueColumn, int offset, Object defaultValue,
                      List<String> partitionColumns, List<String> orderColumns, List<Boolean> ascending,
                      Comparator<Map<String, Object>> orderComparator, WindowFrameSpec frame,
                      String alias, String canonicalKey) {
        this.functionName = Objects.requireNonNull(functionName, "functionName must not be null").toUpperCase();
        this.argument = argument;
        this.valueColumn = valueColumn;
        this.offset = offset;
        this.defaultValue = defaultValue;
        this.partitionColumns = List.copyOf(partitionColumns);
        this.orderColumns = List.copyOf(orderColumns);
        this.ascending = List.copyOf(ascending);
        this.orderComparator = Objects.requireNonNull(orderComparator, "orderComparator must not be null");
        this.frame = Objects.requireNonNull(frame, "frame must not be null");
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

    public List<String> orderColumns() {
        return orderColumns;
    }

    public List<Boolean> ascending() {
        return ascending;
    }

    public Comparator<Map<String, Object>> orderComparator() {
        return orderComparator;
    }

    public WindowFrameSpec frame() {
        return frame;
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

    public String sortSignature() {
        return String.join("\u001f", partitionColumns) + "|" + String.join("\u001f", orderColumns)
                + "|" + ascending;
    }
}
