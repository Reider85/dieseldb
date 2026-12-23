package diesel.sharding;

import java.math.BigDecimal;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class DistributedAggregate {

    private static final String AS_SUFFIX = ") AS ";

    public enum Function {
        COUNT, SUM, MIN, MAX, AVG
    }

    private static final Pattern ITEM = Pattern.compile(
            "(?is)^\\s*(COUNT|SUM|MIN|MAX|AVG)\\s*\\(\\s*(\\*|[A-Za-z_][A-Za-z0-9_$.]*)\\s*\\)"
                    + "(?:\\s+(?:AS\\s+)?([A-Za-z_][A-Za-z0-9_]*))?\\s*$");
    private static final Pattern ANY_AGGREGATE = Pattern.compile(
            "(?i)\\b(COUNT|SUM|MIN|MAX|AVG)\\s*\\(");

    private final Function function;
    private final String column;
    private final String resultKey;
    private final String partialKey;

    private DistributedAggregate(Function function, String column, String alias, int index) {
        this.function = function;
        this.column = column;
        this.resultKey = alias != null ? alias : function.name() + "(" + column + ")";
        this.partialKey = "__DS_AGG_" + index;
    }

    public static DistributedAggregate parseItem(String item, int index) {
        Matcher matcher = ITEM.matcher(item);
        if (!matcher.matches()) {
            return null;
        }
        Function function = Function.valueOf(matcher.group(1).toUpperCase(Locale.ROOT));
        String column = matcher.group(2);
        if (function != Function.COUNT && "*".equals(column)) {
            return null;
        }
        return new DistributedAggregate(function, "*".equals(column) ? null : column,
                matcher.group(3), index);
    }

    public static boolean containsAggregate(String item) {
        return ANY_AGGREGATE.matcher(item).find();
    }

    public Function function() {
        return function;
    }

    public String column() {
        return column;
    }

    public String resultKey() {
        return resultKey;
    }

    public List<String> partialKeys() {
        if (function == Function.AVG) {
            return List.of(partialKey + "_SUM", partialKey + "_CNT");
        }
        return List.of(partialKey);
    }

    public List<String> renderPartialItems() {
        String argument = column == null ? "*" : column;
        if (function == Function.AVG) {
            return List.of("SUM(" + argument + AS_SUFFIX + partialKey + "_SUM",
                    "COUNT(" + argument + AS_SUFFIX + partialKey + "_CNT");
        }
        return List.of(function.name() + "(" + argument + AS_SUFFIX + partialKey);
    }

    public String describe() {
        return function.name() + "(" + (column == null ? "*" : column) + ")";
    }

    public Object mergeValues(List<Object> partials) {
        if (function == Function.AVG) {
            throw new IllegalStateException("AVG requires sum and count partials");
        }
        if (function == Function.COUNT) {
            return sumCounts(partials);
        }
        if (function == Function.MIN || function == Function.MAX) {
            return mergeExtremum(partials);
        }
        return mergeSum(partials);
    }

    private static long sumCounts(List<Object> partials) {
        long total = 0;
        for (Object value : partials) {
            if (value instanceof Number number) {
                total += number.longValue();
            }
        }
        return total;
    }

    private Object mergeExtremum(List<Object> partials) {
        Object best = null;
        for (Object value : partials) {
            if (value == null) {
                continue;
            }
            boolean better = best == null || (function == Function.MIN
                    ? compare(value, best) < 0 : compare(value, best) > 0);
            if (better) {
                best = value;
            }
        }
        return best;
    }

    private static Object mergeSum(List<Object> partials) {
        BigDecimal total = null;
        Object sample = null;
        for (Object value : partials) {
            BigDecimal decimal = decimal(value);
            if (decimal == null) {
                continue;
            }
            total = total == null ? decimal : total.add(decimal);
            if (sample == null) {
                sample = value;
            }
        }
        return total == null ? null : coerce(total, sample);
    }

    public Object mergeAvg(List<Object> sums, List<Object> counts) {
        BigDecimal total = null;
        long count = 0;
        Object sample = null;
        for (Object value : sums) {
            BigDecimal decimal = decimal(value);
            if (decimal == null) {
                continue;
            }
            total = total == null ? decimal : total.add(decimal);
            if (sample == null) {
                sample = value;
            }
        }
        for (Object value : counts) {
            if (value instanceof Number number) {
                count += number.longValue();
            }
        }
        if (total == null || count == 0) {
            return null;
        }
        BigDecimal average = total.divide(BigDecimal.valueOf(count), 12, java.math.RoundingMode.HALF_UP);
        return isIntegralSample(sample) ? average : coerce(average, sample);
    }

    private static boolean isIntegralSample(Object sample) {
        return sample instanceof Long || sample instanceof Integer
                || sample instanceof Short || sample instanceof Byte;
    }

    private static BigDecimal decimal(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof BigDecimal decimal) {
            return decimal;
        }
        return new BigDecimal(value.toString());
    }

    private static Object coerce(BigDecimal value, Object sample) {
        if (sample instanceof BigDecimal) {
            return value;
        }
        if (sample instanceof Long) {
            return value.longValue();
        }
        if (sample instanceof Integer) {
            return value.intValue();
        }
        if (sample instanceof Double) {
            return value.doubleValue();
        }
        if (sample instanceof Float) {
            return value.floatValue();
        }
        if (sample instanceof Short) {
            return value.shortValue();
        }
        if (sample instanceof Byte) {
            return value.byteValue();
        }
        return value;
    }

    @SuppressWarnings("unchecked")
    private static int compare(Object left, Object right) {
        if (left instanceof Number && right instanceof Number) {
            return decimal(left).compareTo(decimal(right));
        }
        return ((Comparable<Object>) left).compareTo(right);
    }
}
