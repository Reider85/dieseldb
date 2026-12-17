package diesel.window;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

public final class AggregateOverFunction implements WindowFunction {
    private static final Set<String> SUPPORTED = Set.of("SUM", "AVG", "COUNT", "MIN", "MAX");

    private final String functionName;
    private final String valueColumn;
    private final Comparator<Map<String, Object>> orderComparator;

    public AggregateOverFunction(String functionName, String valueColumn,
                                 Comparator<Map<String, Object>> orderComparator) {
        String name = Objects.requireNonNull(functionName, "functionName must not be null").toUpperCase();
        if (!SUPPORTED.contains(name)) {
            throw new IllegalArgumentException("Unsupported aggregate window function: " + name);
        }
        if (!name.equals("COUNT") || valueColumn != null) {
            Objects.requireNonNull(valueColumn, "valueColumn must not be null for " + name);
        }
        this.functionName = name;
        this.valueColumn = valueColumn;
        this.orderComparator = Objects.requireNonNull(orderComparator, "orderComparator must not be null");
    }

    @Override
    public void evaluate(List<Map<String, Object>> orderedPartition, String outputKey) {
        evaluate(orderedPartition, outputKey, new WindowFrameEvaluator(
                WindowFrameSpec.defaultFrame(), orderComparator, List.of(), List.of()));
    }

    @Override
    public void evaluate(List<Map<String, Object>> orderedPartition, String outputKey,
                         WindowFrameEvaluator frameEvaluator) {
        int size = orderedPartition.size();
        if (size == 0) {
            return;
        }
        BigDecimal[] prefix = new BigDecimal[size + 1];
        int[] valueCounts = new int[size + 1];
        int[] numericCounts = new int[size + 1];
        prefix[0] = BigDecimal.ZERO;
        for (int i = 0; i < size; i++) {
            Object value = valueColumn == null ? Boolean.TRUE : orderedPartition.get(i).get(valueColumn);
            prefix[i + 1] = value instanceof Number number
                    ? prefix[i].add(new BigDecimal(number.toString())) : prefix[i];
            valueCounts[i + 1] = valueCounts[i] + (value == null ? 0 : 1);
            numericCounts[i + 1] = numericCounts[i] + (value instanceof Number ? 1 : 0);
        }
        for (int i = 0; i < size; i++) {
            int[] bounds = frameEvaluator.boundsAt(i, orderedPartition);
            int start = bounds[0];
            int end = bounds[1];
            switch (functionName) {
                case "COUNT" -> orderedPartition.get(i).put(outputKey, (long)
                        (valueColumn == null ? end - start : valueCounts[end] - valueCounts[start]));
                case "SUM", "AVG" -> {
                    int count = numericCounts[end] - numericCounts[start];
                    if (count == 0) {
                        orderedPartition.get(i).put(outputKey, null);
                    } else {
                        BigDecimal sum = prefix[end].subtract(prefix[start]);
                        BigDecimal result = functionName.equals("AVG")
                                ? sum.divide(BigDecimal.valueOf(count), 12, RoundingMode.HALF_UP) : sum;
                        Object sample = sample(orderedPartition, start, end);
                        Object value = functionName.equals("AVG") && isIntegralSample(sample)
                                ? result : coerce(result, sample);
                        orderedPartition.get(i).put(outputKey, value);
                    }
                }
                default -> orderedPartition.get(i).put(outputKey, extremum(orderedPartition, start, end));
            }
        }
    }

    private Object sample(List<Map<String, Object>> ordered, int start, int end) {
        for (int i = start; i < end; i++) {
            Object value = ordered.get(i).get(valueColumn);
            if (value instanceof Number) {
                return value;
            }
        }
        return null;
    }

    private Object extremum(List<Map<String, Object>> ordered, int start, int end) {
        Object best = null;
        for (int i = start; i < end; i++) {
            Object value = ordered.get(i).get(valueColumn);
            if (value == null) {
                continue;
            }
            if (best == null || (functionName.equals("MIN")
                    ? compareWindowValues(value, best) < 0 : compareWindowValues(value, best) > 0)) {
                best = value;
            }
        }
        return best;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static int compareWindowValues(Object left, Object right) {
        if (left instanceof Number && right instanceof Number) {
            return new BigDecimal(left.toString()).compareTo(new BigDecimal(right.toString()));
        }
        if (left instanceof Comparable && left.getClass().isInstance(right)) {
            return ((Comparable) left).compareTo(right);
        }
        return left.toString().compareTo(right.toString());
    }

    private static boolean isIntegralSample(Object sample) {
        return sample instanceof Long || sample instanceof Integer
                || sample instanceof Short || sample instanceof Byte;
    }

    private static Object coerce(BigDecimal value, Object sample) {
        if (sample instanceof Long) {
            return value.longValue();
        }
        if (sample instanceof Integer) {
            return value.intValue();
        }
        if (sample instanceof Short) {
            return value.shortValue();
        }
        if (sample instanceof Byte) {
            return value.byteValue();
        }
        if (sample instanceof Float) {
            return value.floatValue();
        }
        if (sample instanceof Double) {
            return value.doubleValue();
        }
        return value;
    }
}
