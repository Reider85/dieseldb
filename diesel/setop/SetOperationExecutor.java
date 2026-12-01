package diesel.setop;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

public final class SetOperationExecutor {
    private final List<Supplier<Iterator<Map<String, Object>>>> branches;
    private final List<Boolean> distinct;
    private final List<SetOperator> operators;
    private final List<SetOperationParser.SortKey> orderBy;
    private final Integer limit;
    private final Integer offset;
    private final long maxRows;
    private final SetOperationSchema schema;
    private final boolean anyDistinct;
    private final String operationLabel;
    private final Set<List<Object>> seen = new HashSet<>();

    public SetOperationExecutor(List<Supplier<Iterator<Map<String, Object>>>> branches,
                                List<Boolean> distinct,
                                List<String> declaredColumns,
                                List<SetOperationParser.SortKey> orderBy,
                                Integer limit,
                                Integer offset,
                                long maxRows) {
        this(branches, distinct, unionOperators(distinct.size()), declaredColumns, orderBy, limit, offset, maxRows);
    }

    public SetOperationExecutor(List<Supplier<Iterator<Map<String, Object>>>> branches,
                                List<Boolean> distinct,
                                List<SetOperator> operators,
                                List<String> declaredColumns,
                                List<SetOperationParser.SortKey> orderBy,
                                Integer limit,
                                Integer offset,
                                long maxRows) {
        this(branches, distinct, operators, new SetOperationSchema(declaredColumns), orderBy, limit, offset, maxRows);
    }

    public SetOperationExecutor(List<Supplier<Iterator<Map<String, Object>>>> branches,
                                List<Boolean> distinct,
                                List<SetOperator> operators,
                                SetOperationSchema schema,
                                List<SetOperationParser.SortKey> orderBy,
                                Integer limit,
                                Integer offset,
                                long maxRows) {
        this.branches = List.copyOf(branches);
        this.distinct = List.copyOf(distinct);
        this.operators = Collections.unmodifiableList(new ArrayList<>(operators));
        this.orderBy = List.copyOf(orderBy);
        this.limit = limit;
        this.offset = offset;
        this.maxRows = maxRows;
        this.schema = schema;
        this.anyDistinct = distinct.contains(true);
        SetOperator firstOperator = null;
        for (SetOperator operator : operators) {
            if (operator != null) {
                firstOperator = operator;
                break;
            }
        }
        this.operationLabel = firstOperator == null ? "UNION" : firstOperator.name();
    }

    private static List<SetOperator> unionOperators(int count) {
        List<SetOperator> result = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            result.add(i == 0 ? null : SetOperator.UNION);
        }
        return result;
    }

    public List<Map<String, Object>> execute() {
        List<Map<String, Object>> result = new ArrayList<>();
        for (int branchIndex = 0; branchIndex < branches.size(); branchIndex++) {
            SetOperator operator = operators.get(branchIndex);
            boolean distinctBranch = distinct.get(branchIndex);
            if (operator == null || operator == SetOperator.UNION) {
                if (distinctBranch) {
                    deduplicate(result);
                }
                Iterator<Map<String, Object>> source = branches.get(branchIndex).get();
                while (source.hasNext()) {
                    Map<String, Object> row = schema.normalize(source.next(), branchIndex, operationLabel);
                    if (anyDistinct) {
                        boolean accepted = seen.add(schema.dedupKey(row));
                        if (distinctBranch && !accepted) {
                            continue;
                        }
                    }
                    result.add(row);
                    checkResultRowLimit(result.size());
                }
            } else {
                Map<List<Object>, Integer> rightCounts = new LinkedHashMap<>();
                Iterator<Map<String, Object>> source = branches.get(branchIndex).get();
                while (source.hasNext()) {
                    Map<String, Object> row = schema.normalize(source.next(), branchIndex, operationLabel);
                    rightCounts.merge(schema.dedupKey(row), 1, Integer::sum);
                }
                result = apply(operator, distinctBranch, result, rightCounts);
                seen.clear();
                for (Map<String, Object> row : result) {
                    seen.add(schema.dedupKey(row));
                }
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

    private List<Map<String, Object>> apply(SetOperator operator, boolean distinctBranch,
                                            List<Map<String, Object>> left,
                                            Map<List<Object>, Integer> rightCounts) {
        List<Map<String, Object>> next = new ArrayList<>();
        Map<List<Object>, Integer> remaining = new HashMap<>(rightCounts);
        Set<List<Object>> emitted = distinctBranch ? new HashSet<>() : null;
        for (Map<String, Object> row : left) {
            List<Object> key = schema.dedupKey(row);
            if (operator == SetOperator.INTERSECT) {
                int available = distinctBranch
                        ? (rightCounts.containsKey(key) ? Integer.MAX_VALUE : 0)
                        : remaining.getOrDefault(key, 0);
                if (available <= 0 || (distinctBranch && !emitted.add(key))) {
                    continue;
                }
                next.add(row);
                if (!distinctBranch) {
                    remaining.put(key, available - 1);
                }
            } else {
                if (distinctBranch) {
                    if (rightCounts.containsKey(key) || !emitted.add(key)) {
                        continue;
                    }
                    next.add(row);
                } else {
                    int available = remaining.getOrDefault(key, 0);
                    if (available == 0) {
                        next.add(row);
                    } else {
                        remaining.put(key, available - 1);
                    }
                }
            }
        }
        return next;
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
                    + maxRows + " rows at stage '" + operationLabel + "'. Add LIMIT or a /* MAX_ROWS=N */ hint to override.");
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
