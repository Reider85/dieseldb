package diesel.window;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public record WindowSpec(String functionName, int argument, String valueColumn, int offset, Object defaultValue, List<String> partitionColumns, List<String> orderColumns, List<Boolean> ascending, Comparator<Map<String, Object>> orderComparator, WindowFrameSpec frame, String alias, String canonicalKey) {
    public WindowSpec {
        functionName = Objects.requireNonNull(functionName, "functionName must not be null").toUpperCase();
        partitionColumns = List.copyOf(partitionColumns);
        orderColumns = List.copyOf(orderColumns);
        ascending = List.copyOf(ascending);
        orderComparator = Objects.requireNonNull(orderComparator, "orderComparator must not be null");
        frame = Objects.requireNonNull(frame, "frame must not be null");
    }

    public Comparator<Map<String, Object>> orderComparator() {
        return orderComparator;
    }

    public String outputKey() {
        if (alias != null) {
            return alias;
        }
        if (canonicalKey != null) {
            return canonicalKey;
        }
        return functionName + "() OVER ()";
    }

    public String sortSignature() {
        return String.join("\u001f", partitionColumns) + "|" + String.join("\u001f", orderColumns)
                + "|" + ascending;
    }
}
