package diesel.optimizer;

import java.util.List;
import java.util.Objects;

public record ColumnFilter(String column, FilterOperator operator, Object value, List<Object> inValues, boolean negated, boolean grouped, boolean columnComparison) {
    public ColumnFilter {
        inValues = inValues == null ? List.of()
                : inValues.stream().filter(Objects::nonNull).toList();
    }

    public static ColumnFilter equality(String column, Object value) {
        return new ColumnFilter(column, FilterOperator.EQUALS, value, null, false, false, false);
    }

    public static ColumnFilter range(String column, FilterOperator operator, Object value) {
        return new ColumnFilter(column, operator, value, null, false, false, false);
    }

    public static ColumnFilter in(String column, List<Object> values) {
        return new ColumnFilter(column, FilterOperator.IN, null, values, false, false, false);
    }

    public String getColumn() {
        return column;
    }

    public FilterOperator getOperator() {
        return operator;
    }

    public Object getValue() {
        return value;
    }

    public List<Object> getInValues() {
        return inValues;
    }

    public boolean isNegated() {
        return negated;
    }

    public boolean isGrouped() {
        return grouped;
    }

    public boolean isColumnComparison() {
        return columnComparison;
    }

    public boolean isIndexable() {
        return !negated && !grouped && !columnComparison && column != null && operator != null
                && operator != FilterOperator.NOT_EQUALS && operator != FilterOperator.LIKE
                && operator != FilterOperator.NOT_LIKE && operator != FilterOperator.OTHER;
    }
}
