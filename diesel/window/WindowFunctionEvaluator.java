package diesel.window;

import java.util.ArrayList;
import java.util.HashMap;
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
        Map<String, List<List<Map<String, Object>>>> sortedPartitions = new HashMap<>();
        for (WindowSpec spec : specs) {
            WindowFunction function = createFunction(spec);
            List<List<Map<String, Object>>> partitions = sortedPartitions.computeIfAbsent(
                    spec.sortSignature(), key -> sortedPartitions(rows, spec));
            WindowFrameEvaluator frameEvaluator = new WindowFrameEvaluator(spec.frame(),
                    spec.orderComparator(), spec.orderColumns(), spec.ascending());
            for (List<Map<String, Object>> ordered : partitions) {
                function.evaluate(ordered, spec.outputKey(), frameEvaluator);
            }
        }
    }

    public static WindowFunction createFunction(WindowSpec spec) {
        return switch (spec.functionName()) {
            case "ROW_NUMBER" -> new RowNumberFunction();
            case "RANK" -> new RankFunction(spec.orderComparator());
            case "DENSE_RANK" -> new DenseRankFunction(spec.orderComparator());
            case "NTILE" -> new NtileFunction(spec.argument());
            case "LAG" -> new LagFunction(spec.valueColumn(), spec.offset(), spec.defaultValue());
            case "LEAD" -> new LeadFunction(spec.valueColumn(), spec.offset(), spec.defaultValue());
            case "FIRST_VALUE" -> new FirstValueFunction(spec.valueColumn());
            case "LAST_VALUE" -> new LastValueFunction(spec.valueColumn());
            case "NTH_VALUE" -> new NthValueFunction(spec.valueColumn(), spec.offset());
            case "SUM", "AVG", "COUNT", "MIN", "MAX" ->
                    new AggregateOverFunction(spec.functionName(), spec.valueColumn(), spec.orderComparator());
            default -> throw new IllegalArgumentException("Unsupported window function: " + spec.functionName());
        };
    }

    private static List<List<Map<String, Object>>> sortedPartitions(List<Map<String, Object>> rows,
                                                                    WindowSpec spec) {
        List<List<Map<String, Object>>> result = new ArrayList<>();
        for (List<Map<String, Object>> partition : partitionBy(rows, spec.partitionColumns())) {
            List<Map<String, Object>> ordered = new ArrayList<>(partition);
            ordered.sort(spec.orderComparator());
            result.add(ordered);
        }
        return result;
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
