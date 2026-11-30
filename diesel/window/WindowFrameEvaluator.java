package diesel.window;

import java.math.BigDecimal;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static diesel.window.WindowFrameSpec.Boundary;
import static diesel.window.WindowFrameSpec.BoundaryKind;
import static diesel.window.WindowFrameSpec.Mode;

public final class WindowFrameEvaluator {
    private final WindowFrameSpec spec;
    private final Comparator<Map<String, Object>> orderComparator;
    private final List<String> orderColumns;
    private final List<Boolean> ascending;

    public WindowFrameEvaluator(WindowFrameSpec spec, Comparator<Map<String, Object>> orderComparator,
                                List<String> orderColumns, List<Boolean> ascending) {
        this.spec = Objects.requireNonNull(spec, "spec must not be null");
        this.orderComparator = Objects.requireNonNull(orderComparator, "orderComparator must not be null");
        this.orderColumns = List.copyOf(orderColumns);
        this.ascending = List.copyOf(ascending);
    }

    public int[] boundsAt(int rowIndex, List<Map<String, Object>> ordered) {
        int size = ordered.size();
        int start;
        int end;
        if (spec.mode() == Mode.ROWS) {
            start = rowsStartIndex(rowIndex, spec.start(), size);
            end = rowsEndIndex(rowIndex, spec.end(), size);
        } else {
            start = rangeStart(rowIndex, ordered);
            end = rangeEnd(rowIndex, ordered);
        }
        start = Math.max(0, Math.min(size, start));
        end = Math.max(0, Math.min(size, end));
        if (end < start) {
            end = start;
        }
        return new int[]{start, end};
    }

    private static int rowsStartIndex(int rowIndex, Boundary boundary, int size) {
        return switch (boundary.kind()) {
            case UNBOUNDED_PRECEDING -> 0;
            case PRECEDING -> rowIndex - boundary.offset().intValueExact();
            case CURRENT_ROW -> rowIndex;
            case FOLLOWING -> rowIndex + boundary.offset().intValueExact();
            case UNBOUNDED_FOLLOWING -> size;
        };
    }

    private static int rowsEndIndex(int rowIndex, Boundary boundary, int size) {
        return switch (boundary.kind()) {
            case UNBOUNDED_PRECEDING -> 0;
            case PRECEDING -> rowIndex - boundary.offset().intValueExact() + 1;
            case CURRENT_ROW -> rowIndex + 1;
            case FOLLOWING -> rowIndex + boundary.offset().intValueExact() + 1;
            case UNBOUNDED_FOLLOWING -> size;
        };
    }

    private int rangeStart(int rowIndex, List<Map<String, Object>> ordered) {
        Boundary boundary = spec.start();
        return switch (boundary.kind()) {
            case UNBOUNDED_PRECEDING -> 0;
            case UNBOUNDED_FOLLOWING -> ordered.size();
            case CURRENT_ROW -> firstPeer(rowIndex, ordered);
            case PRECEDING -> lowerIndex(rowIndex, ordered, threshold(rowIndex, ordered, boundary, true));
            case FOLLOWING -> lowerIndex(rowIndex, ordered, threshold(rowIndex, ordered, boundary, false));
        };
    }

    private int rangeEnd(int rowIndex, List<Map<String, Object>> ordered) {
        Boundary boundary = spec.end();
        return switch (boundary.kind()) {
            case UNBOUNDED_PRECEDING -> 0;
            case UNBOUNDED_FOLLOWING -> ordered.size();
            case CURRENT_ROW -> lastPeer(rowIndex, ordered) + 1;
            case PRECEDING -> lowerIndex(rowIndex, ordered, threshold(rowIndex, ordered, boundary, true));
            case FOLLOWING -> upperIndex(rowIndex, ordered, threshold(rowIndex, ordered, boundary, false));
        };
    }

    private BigDecimal threshold(int rowIndex, List<Map<String, Object>> ordered, Boundary boundary,
                                 boolean preceding) {
        BigDecimal offset = boundary.offset();
        if (offset.signum() == 0) {
            return numericValue(ordered.get(rowIndex));
        }
        if (orderColumns.isEmpty()) {
            throw new IllegalArgumentException("RANGE frame offsets require an ORDER BY column");
        }
        if (orderColumns.size() > 1) {
            throw new IllegalArgumentException("RANGE frame offsets require a single ORDER BY column");
        }
        BigDecimal current = numericValue(ordered.get(rowIndex));
        boolean ascendingOrder = ascending.isEmpty() || ascending.get(0);
        BigDecimal delta = preceding ? offset.negate() : offset;
        return ascendingOrder ? current.add(delta) : current.subtract(delta);
    }

    private BigDecimal numericValue(Map<String, Object> row) {
        if (orderColumns.isEmpty()) {
            throw new IllegalArgumentException("RANGE frame offsets require an ORDER BY column");
        }
        Object value = row.get(orderColumns.get(0));
        if (!(value instanceof Number)) {
            throw new IllegalArgumentException("RANGE frame offsets require a numeric ORDER BY column: "
                    + orderColumns.get(0));
        }
        return new BigDecimal(value.toString());
    }

    private boolean ascendingOrder() {
        return ascending.isEmpty() || ascending.get(0);
    }

    private int lowerIndex(int rowIndex, List<Map<String, Object>> ordered, BigDecimal threshold) {
        for (int i = 0; i < ordered.size(); i++) {
            int comparison = numericValue(ordered.get(i)).compareTo(threshold);
            if (ascendingOrder() ? comparison >= 0 : comparison <= 0) {
                return i;
            }
        }
        return ordered.size();
    }

    private int upperIndex(int rowIndex, List<Map<String, Object>> ordered, BigDecimal threshold) {
        for (int i = 0; i < ordered.size(); i++) {
            int comparison = numericValue(ordered.get(i)).compareTo(threshold);
            if (ascendingOrder() ? comparison > 0 : comparison < 0) {
                return i;
            }
        }
        return ordered.size();
    }

    private int firstPeer(int rowIndex, List<Map<String, Object>> ordered) {
        Map<String, Object> current = ordered.get(rowIndex);
        int first = rowIndex;
        while (first > 0 && orderComparator.compare(ordered.get(first - 1), current) == 0) {
            first--;
        }
        return first;
    }

    private int lastPeer(int rowIndex, List<Map<String, Object>> ordered) {
        Map<String, Object> current = ordered.get(rowIndex);
        int last = rowIndex;
        while (last < ordered.size() - 1 && orderComparator.compare(ordered.get(last + 1), current) == 0) {
            last++;
        }
        return last;
    }
}
