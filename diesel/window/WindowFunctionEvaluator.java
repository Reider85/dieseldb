package diesel.window;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class WindowFunctionEvaluator {
    private final List<WindowSpec> specs;

    public WindowFunctionEvaluator(List<WindowSpec> specs) {
        this.specs = List.copyOf(specs);
    }

    public void apply(List<Map<String, Object>> rows) {
        if (rows.isEmpty() || specs.isEmpty()) {
            return;
        }
        for (WindowSpec spec : specs) {
            WindowFunction function = createFunction(spec);
            for (List<Map<String, Object>> partition : partitionBy(rows, spec.partitionColumns())) {
                List<Map<String, Object>> ordered = new ArrayList<>(partition);
                ordered.sort(spec.orderComparator());
                function.evaluate(ordered, spec.outputKey());
            }
        }
    }

    public static WindowFunction createFunction(WindowSpec spec) {
        return switch (spec.functionName()) {
            case "ROW_NUMBER" -> new RowNumberFunction();
            case "RANK" -> new RankFunction(spec.orderComparator());
            case "DENSE_RANK" -> new DenseRankFunction(spec.orderComparator());
            case "NTILE" -> new NtileFunction(spec.argument());
            default -> throw new IllegalArgumentException("Unsupported window function: " + spec.functionName());
        };
    }

    private static List<List<Map<String, Object>>> partitionBy(List<Map<String, Object>> rows,
                                                               List<String> columns) {
        if (columns.isEmpty()) {
            return List.of(rows);
        }
        Map<String, List<Map<String, Object>>> groups = new LinkedHashMap<>();
        for (Map<String, Object> row : rows) {
            groups.computeIfAbsent(partitionKey(row, columns), key -> new ArrayList<>()).add(row);
        }
        return new ArrayList<>(groups.values());
    }

    private static String partitionKey(Map<String, Object> row, List<String> columns) {
        StringBuilder key = new StringBuilder();
        for (String column : columns) {
            key.append('\u001f').append(String.valueOf(row.get(column)));
        }
        return key.toString();
    }
}
