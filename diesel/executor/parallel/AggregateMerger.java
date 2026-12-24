package diesel.executor.parallel;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Merges per-worker partial aggregates (prompt4 #133): SUM of sums, COUNT of
 * counts, MIN of mins, MAX of maxes, AVG from the merged SUM/COUNT. GROUP BY
 * groups are merged by key so no group is emitted twice.
 */
public final class AggregateMerger {

    private AggregateMerger() {
        throw new AssertionError("Utility class, do not instantiate");
    }

    public static List<Map<String, Object>> merge(List<PartialAggregate> parts,
                                                   List<PartialAggregate.Spec> specs,
                                                   List<String> groupOutputs,
                                                   List<String> selectedColumns) {
        if (parts == null) {
            parts = List.of();
        }
        if (specs == null || specs.isEmpty() || (!groupOutputs.isEmpty() && parts.isEmpty())) {
            return List.of();
        }
        if (groupOutputs.isEmpty()) {
            return mergeUngrouped(parts, specs, selectedColumns);
        }
        return mergeGrouped(parts, specs, groupOutputs, selectedColumns);
    }

    private static List<Map<String, Object>> mergeUngrouped(List<PartialAggregate> parts,
                                                            List<PartialAggregate.Spec> specs,
                                                            List<String> selectedColumns) {
        Map<String, List<Object>> values = new LinkedHashMap<>();
        Map<String, Object> sample = null;
        for (PartialAggregate part : parts) {
            collect(part.ungroupedPartials(), values);
            if (sample == null && part.ungroupedSample() != null) {
                sample = part.ungroupedSample();
            }
        }
        Map<String, Object> row = new LinkedHashMap<>();
        if (sample != null) {
            fillSelected(row, sample, selectedColumns);
        }
        appendAggregates(row, specs, values);
        return List.of(row);
    }

    private static List<Map<String, Object>> mergeGrouped(List<PartialAggregate> parts,
                                                          List<PartialAggregate.Spec> specs,
                                                          List<String> groupOutputs,
                                                          List<String> selectedColumns) {
        Map<List<Object>, Map<String, List<Object>>> buckets = new java.util.HashMap<>();
        Map<List<Object>, Map<String, Object>> samples = new LinkedHashMap<>();
        for (PartialAggregate part : parts) {
            collectGroupedPartials(part, buckets, samples);
        }
        List<Map<String, Object>> rows = new ArrayList<>(buckets.size());
        for (Map.Entry<List<Object>, Map<String, List<Object>>> entry : buckets.entrySet()) {
            rows.add(buildGroupedRow(entry, specs, groupOutputs, samples.get(entry.getKey()), selectedColumns));
        }
        return rows;
    }

    private static void collectGroupedPartials(PartialAggregate part,
                                               Map<List<Object>, Map<String, List<Object>>> buckets,
                                               Map<List<Object>, Map<String, Object>> samples) {
        part.groupedPartials().forEach((key, partials) -> collectInto(
                buckets.computeIfAbsent(key, ignored -> new LinkedHashMap<>()), partials));
        part.samples().forEach((key, sample) -> samples.putIfAbsent(key, sample));
    }

    private static Map<String, Object> buildGroupedRow(
            Map.Entry<List<Object>, Map<String, List<Object>>> entry,
            List<PartialAggregate.Spec> specs, List<String> groupOutputs,
            Map<String, Object> sample, List<String> selectedColumns) {
        Map<String, Object> row = new LinkedHashMap<>();
        for (int i = 0; i < groupOutputs.size(); i++) {
            row.put(groupOutputs.get(i), entry.getKey().get(i));
        }
        appendAggregates(row, specs, entry.getValue());
        if (sample != null) {
            fillSelected(row, sample, selectedColumns);
        }
        return row;
    }

    private static void appendAggregates(Map<String, Object> row,
                                         List<PartialAggregate.Spec> specs,
                                         Map<String, List<Object>> values) {
        for (int i = 0; i < specs.size(); i++) {
            PartialAggregate.Spec spec = specs.get(i);
            row.put(spec.resultKey(), finalizeAggregate(spec, i, values));
        }
    }

    private static void collect(Map<String, Object> partials, Map<String, List<Object>> values) {
        collectInto(values, partials);
    }

    private static void collectInto(Map<String, List<Object>> values, Map<String, Object> partials) {
        partials.forEach((key, value) -> values.computeIfAbsent(key, ignored -> new ArrayList<>()).add(value));
    }

    private static void fillSelected(Map<String, Object> row, Map<String, Object> sample,
                                     List<String> selectedColumns) {
        for (String column : selectedColumns) {
            if (!row.containsKey(column) && sample.containsKey(column)) {
                row.put(column, sample.get(column));
            }
        }
    }

    private static Object finalizeAggregate(PartialAggregate.Spec spec, int index,
                                            Map<String, List<Object>> values) {
        return switch (spec.function()) {
            case "COUNT" -> sumCounts(values.getOrDefault(spec.partialKey(index), List.of()));
            case "SUM" -> coerce(sumDecimals(values.getOrDefault(spec.sumKey(index), List.of())),
                    spec.columnType());
            case "AVG" -> mergeAvg(spec, index, values);
            case "MIN", "MAX" -> extreme(values.getOrDefault(spec.partialKey(index), List.of()),
                    "MIN".equals(spec.function()));
            default -> unsupportedAggregate(spec.function());
        };
    }

    private static Object unsupportedAggregate(String function) {
        throw new IllegalArgumentException("Unsupported parallel aggregate: " + function);
    }

    private static long sumCounts(List<Object> partials) {
        long total = 0L;
        for (Object value : partials) {
            if (value instanceof Number number) {
                total += number.longValue();
            }
        }
        return total;
    }

    private static BigDecimal sumDecimals(List<Object> partials) {
        BigDecimal total = null;
        for (Object value : partials) {
            BigDecimal decimal = PartialAggregate.decimal((Number) value);
            total = total == null ? decimal : total.add(decimal);
        }
        return total;
    }

    private static Object mergeAvg(PartialAggregate.Spec spec, int index,
                                   Map<String, List<Object>> values) {
        BigDecimal total = sumDecimals(values.getOrDefault(spec.sumKey(index), List.of()));
        long count = sumCounts(values.getOrDefault(spec.countKey(index), List.of()));
        if (total == null || count == 0) {
            return null;
        }
        double average = total.doubleValue() / count;
        BigDecimal result = BigDecimal.valueOf(average);
        if (isIntegralColumnType(spec.columnType())) {
            return result.setScale(12, RoundingMode.HALF_UP);
        }
        return coerce(result, spec.columnType());
    }

    private static boolean isIntegralColumnType(Class<?> columnType) {
        return columnType == Integer.class || columnType == Long.class
                || columnType == Short.class || columnType == Byte.class;
    }

    private static Object extreme(List<Object> partials, boolean minimum) {
        Object best = null;
        for (Object value : partials) {
            if (value == null) {
                continue;
            }
            if (best == null || (minimum
                    ? PartialAggregate.compare(value, best) < 0
                    : PartialAggregate.compare(value, best) > 0)) {
                best = value;
            }
        }
        return best;
    }

    private static Object coerce(BigDecimal value, Class<?> type) {
        if (value == null || type == null) {
            return value;
        }
        if (type == Float.class) {
            return value.floatValue();
        }
        if (type == Double.class) {
            return value.doubleValue();
        }
        if (type == Integer.class) {
            return value.intValue();
        }
        if (type == Long.class) {
            return value.longValue();
        }
        if (type == Short.class) {
            return value.shortValue();
        }
        if (type == Byte.class) {
            return value.byteValue();
        }
        return value;
    }

    static int compare(Object left, Object right) {
        return PartialAggregate.compare(left, right);
    }
}
