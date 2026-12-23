package diesel.sharding;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class ResultMerger {
    public static final class OutputColumn {
        public final String resultKey;
        public final String partialKey;
        public final DistributedAggregate aggregate;

        public OutputColumn(String resultKey, String partialKey, DistributedAggregate aggregate) {
            this.resultKey = resultKey;
            this.partialKey = partialKey;
            this.aggregate = aggregate;
        }
    }

    private static final class Bucket {
        private final Map<String, Object> groupValues = new LinkedHashMap<>();
        private final Map<String, List<Object>> partials = new LinkedHashMap<>();
    }

    private final List<OutputColumn> columns;

    public ResultMerger(List<OutputColumn> columns) {
        this.columns = List.copyOf(columns);
    }

    public List<Map<String, Object>> merge(List<Object> shardResults) {
        Map<List<Object>, Bucket> groups = new LinkedHashMap<>();
        boolean grouped = columns.stream().anyMatch(column -> column.aggregate == null);
        if (!grouped) {
            groups.put(new ArrayList<>(), new Bucket());
        }
        for (Object shardResult : shardResults) {
            if (shardResult instanceof List<?> rows) {
                accumulateShardRows(groups, rows);
            }
        }
        List<Map<String, Object>> merged = new ArrayList<>();
        for (Bucket bucket : groups.values()) {
            merged.add(mergeBucket(bucket));
        }
        return merged;
    }

    private void accumulateShardRows(Map<List<Object>, Bucket> groups, List<?> rows) {
        for (Object rowValue : rows) {
            if (rowValue instanceof Map<?, ?> rawRow) {
                accumulateRow(groups, rawRow);
            }
        }
    }

    private void accumulateRow(Map<List<Object>, Bucket> groups, Map<?, ?> rawRow) {
        Map<String, Object> row = new LinkedHashMap<>();
        rawRow.forEach((key, value) -> row.put(String.valueOf(key), value));
        Bucket bucket = groups.computeIfAbsent(groupKey(row), ignored -> new Bucket());
        for (OutputColumn column : columns) {
            if (column.aggregate == null) {
                bucket.groupValues.putIfAbsent(column.resultKey,
                        groupValue(row, column.partialKey));
            } else {
                accumulatePartials(bucket, row, column.aggregate);
            }
        }
    }

    private List<Object> groupKey(Map<String, Object> row) {
        List<Object> groupKey = new ArrayList<>();
        for (OutputColumn column : columns) {
            if (column.aggregate == null) {
                groupKey.add(groupValue(row, column.partialKey));
            }
        }
        return groupKey;
    }

    private static void accumulatePartials(Bucket bucket, Map<String, Object> row,
                                           DistributedAggregate aggregate) {
        for (String key : aggregate.partialKeys()) {
            bucket.partials.computeIfAbsent(key, ignored -> new ArrayList<>()).add(row.get(key));
        }
    }

    private Map<String, Object> mergeBucket(Bucket bucket) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (OutputColumn column : columns) {
            result.put(column.resultKey, mergeColumn(bucket, column));
        }
        return result;
    }

    private static Object mergeColumn(Bucket bucket, OutputColumn column) {
        if (column.aggregate == null) {
            return bucket.groupValues.get(column.resultKey);
        }
        List<String> keys = column.aggregate.partialKeys();
        return keys.size() == 1
                ? column.aggregate.mergeValues(bucket.partials.getOrDefault(keys.get(0), List.of()))
                : column.aggregate.mergeAvg(
                        bucket.partials.getOrDefault(keys.get(0), List.of()),
                        bucket.partials.getOrDefault(keys.get(1), List.of()));
    }

    private static Object groupValue(Map<String, Object> row, String key) {
        Object value = row.get(key);
        if (value != null) {
            return value;
        }
        value = row.get(key.toUpperCase(java.util.Locale.ROOT));
        if (value != null) {
            return value;
        }
        return row.get(key.toLowerCase(java.util.Locale.ROOT));
    }
}
