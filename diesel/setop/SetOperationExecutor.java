package diesel.setop;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

public final class SetOperationExecutor {
    private final List<Supplier<Iterator<Map<String, Object>>>> branches;
    private final List<Boolean> distinct;
    private final List<SetOperationParser.SortKey> orderBy;
    private final Integer limit;
    private final Integer offset;
    private final long maxRows;
    private final SetOperationSchema schema;
    private final boolean anyDistinct;
    private final Set<List<Object>> seen = new HashSet<>();

    public SetOperationExecutor(List<Supplier<Iterator<Map<String, Object>>>> branches,
                                List<Boolean> distinct,
                                List<String> declaredColumns,
                                List<SetOperationParser.SortKey> orderBy,
                                Integer limit,
                                Integer offset,
                                long maxRows) {
        this.branches = List.copyOf(branches);
        this.distinct = List.copyOf(distinct);
        this.orderBy = List.copyOf(orderBy);
        this.limit = limit;
        this.offset = offset;
        this.maxRows = maxRows;
        this.schema = new SetOperationSchema(declaredColumns);
        this.anyDistinct = distinct.contains(true);
    }

    public List<Map<String, Object>> execute() {
        List<Map<String, Object>> result = new ArrayList<>();
        for (int branchIndex = 0; branchIndex < branches.size(); branchIndex++) {
            boolean distinctBranch = distinct.get(branchIndex);
            if (distinctBranch) {
                deduplicate(result);
            }
            Iterator<Map<String, Object>> source = branches.get(branchIndex).get();
            while (source.hasNext()) {
                Map<String, Object> row = schema.normalize(source.next(), branchIndex);
                if (anyDistinct) {
                    boolean accepted = seen.add(schema.dedupKey(row));
                    if (distinctBranch && !accepted) {
                        continue;
                    }
                }
                result.add(row);
                checkResultRowLimit(result.size());
            }
        }
        if (!orderBy.isEmpty() && !result.isEmpty()) {
            List<String> keys = new ArrayList<>();
            for (SetOperationParser.SortKey key : orderBy) {
                keys.add(resolveColumn(key.column()));
            }
            result.sort(buildComparator(keys));
        }
        return slice(result);
    }

    private void deduplicate(List<Map<String, Object>> result) {
        if (!anyDistinct || result.isEmpty()) {
            return;
        }
        Set<List<Object>> fresh = new HashSet<>();
        List<Map<String, Object>> unique = new ArrayList<>(result.size());
        for (Map<String, Object> row : result) {
            if (fresh.add(schema.dedupKey(row))) {
                unique.add(row);
            }
        }
        result.clear();
        result.addAll(unique);
        seen.clear();
        seen.addAll(fresh);
    }

    private List<Map<String, Object>> slice(List<Map<String, Object>> rows) {
        int from = offset == null ? 0 : Math.min(offset, rows.size());
        int to = limit == null ? rows.size() : Math.min(from + limit, rows.size());
        return new ArrayList<>(rows.subList(from, Math.max(from, to)));
    }

    private Comparator<Map<String, Object>> buildComparator(List<String> keys) {
        return (left, right) -> {
            for (int i = 0; i < keys.size(); i++) {
                SetOperationParser.SortKey sortKey = orderBy.get(i);
                Object first = left.get(keys.get(i));
                Object second = right.get(keys.get(i));
                if (first == null && second == null) {
                    continue;
                }
                if (first == null) {
                    return sortKey.ascending() ? -1 : 1;
                }
                if (second == null) {
                    return sortKey.ascending() ? 1 : -1;
                }
                int comparison = compareValues(first, second);
                if (comparison != 0) {
                    return sortKey.ascending() ? comparison : -comparison;
                }
            }
            return 0;
        };
    }

    private String resolveColumn(String column) {
        for (String candidate : schema.getColumns()) {
            if (candidate.equalsIgnoreCase(column)) {
                return candidate;
            }
        }
        throw new IllegalArgumentException("Unknown column in set operation ORDER BY: " + column);
    }

    private void checkResultRowLimit(int size) {
        if (maxRows > 0 && size >= maxRows) {
            throw new IllegalArgumentException("Query result exceeds the maximum allowed row limit of "
                    + maxRows + " rows at stage 'UNION'. Add LIMIT or a /* MAX_ROWS=N */ hint to override.");
        }
    }

    private static int compareValues(Object left, Object right) {
        if (left instanceof BigDecimal first && right instanceof BigDecimal second) {
            return first.compareTo(second);
        }
        if (left instanceof Number first && right instanceof Number second) {
            return new BigDecimal(first.toString()).compareTo(new BigDecimal(second.toString()));
        }
        if (left instanceof LocalDate first && right instanceof LocalDate second) {
            return first.compareTo(second);
        }
        if (left instanceof LocalDateTime first && right instanceof LocalDateTime second) {
            return first.compareTo(second);
        }
        if (left instanceof Boolean first && right instanceof Boolean second) {
            return first.compareTo(second);
        }
        if (left instanceof java.util.UUID first && right instanceof java.util.UUID second) {
            return first.compareTo(second);
        }
        if (left instanceof String first && right instanceof String second) {
            return first.compareTo(second);
        }
        if (left instanceof Character first && right instanceof Character second) {
            return first.compareTo(second);
        }
        throw new IllegalArgumentException("Incompatible types for comparison: "
                + left.getClass() + " and " + right.getClass());
    }
}
