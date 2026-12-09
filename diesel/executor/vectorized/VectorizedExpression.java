package diesel.executor.vectorized;

import java.util.Locale;
import java.util.Objects;

/**
 * Vectorized expression tree operating on a whole {@link Batch} at a time.
 *
 * Value expressions ({@link #column(String)}, {@link #add}, {@link #lower})
 * produce a new {@link Column}; predicates ({@link #greaterThan}, {@link #and},
 * {@link #or}) expose a row mask. SQL UNKNOWN (a null operand) never matches.
 * AND/OR narrow the {@code active} mask before evaluating their right child,
 * so rows already decided by the left child are not computed at all.
 */
public abstract class VectorizedExpression {

    protected VectorizedExpression() {
    }

    /** Evaluates a value expression into a new column with {@code batch.rowCount()} rows. */
    public abstract Column evaluate(Batch batch);

    public final boolean[] evaluateMask(Batch batch) {
        return evaluateMask(batch, null);
    }

    /**
     * Evaluates a predicate into a selection mask. {@code active == null} means
     * every row is still in play; otherwise rows marked false are skipped.
     */
    public boolean[] evaluateMask(Batch batch, boolean[] active) {
        Column value = evaluate(batch);
        boolean[] result = new boolean[value.size()];
        for (int row = 0; row < result.length; row++) {
            result[row] = isActive(active, row) && !value.isNull(row)
                    && Integer.valueOf(1).equals(value.getObject(row));
        }
        return result;
    }

    protected static boolean isActive(boolean[] active, int row) {
        return active == null || (row < active.length && active[row]);
    }

    public static VectorizedExpression column(String name) {
        return new ColumnExpression(name);
    }

    public static VectorizedExpression literal(Object value) {
        return new LiteralExpression(value);
    }

    public static VectorizedExpression add(VectorizedExpression left, Object right) {
        return new AddExpression(left, literal(right));
    }

    public static VectorizedExpression add(Object left, VectorizedExpression right) {
        return new AddExpression(literal(left), right);
    }

    public static VectorizedExpression greaterThan(VectorizedExpression left, Object right) {
        return new CompareExpression(left, literal(right), CompareOperator.GREATER_THAN);
    }

    public static VectorizedExpression lessThan(VectorizedExpression left, Object right) {
        return new CompareExpression(left, literal(right), CompareOperator.LESS_THAN);
    }

    public static VectorizedExpression equalTo(VectorizedExpression left, Object right) {
        return new CompareExpression(left, literal(right), CompareOperator.EQUALS);
    }

    public static VectorizedExpression lower(VectorizedExpression operand) {
        return new LowerExpression(operand);
    }

    public static VectorizedExpression lower(String columnName) {
        return new LowerExpression(column(columnName));
    }

    public static VectorizedExpression and(VectorizedExpression left, VectorizedExpression right) {
        return new BooleanExpression(left, right, true);
    }

    public static VectorizedExpression or(VectorizedExpression left, VectorizedExpression right) {
        return new BooleanExpression(left, right, false);
    }

    private enum CompareOperator { GREATER_THAN, LESS_THAN, EQUALS }

    private static Column newColumn(String name, Class<?> type, int size) {
        if (type == int.class || type == Integer.class || type == short.class || type == Short.class
                || type == byte.class || type == Byte.class) {
            return new IntColumn(name, size);
        }
        if (type == long.class || type == Long.class) {
            return new LongColumn(name, size);
        }
        if (type == double.class || type == Double.class || type == float.class || type == Float.class) {
            return new DoubleColumn(name, size);
        }
        if (type == null || type == String.class || type == CharSequence.class) {
            return new StringColumn(name, size);
        }
        throw new IllegalArgumentException("Unsupported vectorized expression type: " + type.getName());
    }

    private static Object coerce(Object value, Class<?> type) {
        if (value == null) {
            return null;
        }
        if (type == int.class || type == Integer.class || type == short.class || type == Short.class
                || type == byte.class || type == Byte.class) {
            return value instanceof Number number ? number.intValue() : Integer.parseInt(value.toString().trim());
        }
        if (type == long.class || type == Long.class) {
            return value instanceof Number number ? number.longValue() : Long.parseLong(value.toString().trim());
        }
        if (type == double.class || type == Double.class || type == float.class || type == Float.class) {
            return value instanceof Number number ? number.doubleValue() : Double.parseDouble(value.toString().trim());
        }
        return value.toString();
    }

    @FunctionalInterface
    private interface ValueAt {
        Object get(int row);
    }

    private static Column fill(String name, Class<?> type, int size, ValueAt valueAt) {
        Column result = newColumn(name, type, size);
        for (int row = 0; row < size; row++) {
            result.append(valueAt.get(row));
        }
        return result;
    }

    private static final class ColumnExpression extends VectorizedExpression {

        private final String name;

        private ColumnExpression(String name) {
            this.name = Objects.requireNonNull(name, "name");
        }

        @Override
        public Column evaluate(Batch batch) {
            return batch.column(name);
        }
    }

    private static final class LiteralExpression extends VectorizedExpression {

        private final Object value;

        private LiteralExpression(Object value) {
            if (value == null) {
                throw new IllegalArgumentException("A vectorized literal cannot be null");
            }
            this.value = value;
        }

        @Override
        public Column evaluate(Batch batch) {
            int size = batch.rowCount();
            return fill("literal", value.getClass(), size, row -> value);
        }
    }

    private static final class AddExpression extends VectorizedExpression {

        private final VectorizedExpression left;
        private final VectorizedExpression right;

        private AddExpression(VectorizedExpression left, VectorizedExpression right) {
            this.left = Objects.requireNonNull(left, "left");
            this.right = Objects.requireNonNull(right, "right");
        }

        @Override
        public Column evaluate(Batch batch) {
            Column source = left.evaluate(batch);
            int size = source.size();
            if (source instanceof IntColumn ints && right instanceof LiteralExpression literal) {
                int[] values = SimdAccelerator.addConstant(ints.values(),
                        ((Number) coerce(literal.value, int.class)).intValue(), size);
                return fill("sum", int.class, size, row -> source.isNull(row) ? null : values[row]);
            }
            if (source instanceof LongColumn longs && right instanceof LiteralExpression literal) {
                long[] values = SimdAccelerator.addConstant(longs.values(),
                        ((Number) coerce(literal.value, long.class)).longValue(), size);
                return fill("sum", long.class, size, row -> source.isNull(row) ? null : values[row]);
            }
            if (source instanceof DoubleColumn doubles && right instanceof LiteralExpression literal) {
                double[] values = SimdAccelerator.addConstant(doubles.values(),
                        ((Number) coerce(literal.value, double.class)).doubleValue(), size);
                return fill("sum", double.class, size, row -> source.isNull(row) ? null : values[row]);
            }
            Column operand = right.evaluate(batch);
            Class<?> type = source instanceof StringColumn ? String.class : double.class;
            return fill("sum", type, size, row -> {
                Object a = source.getObject(row);
                Object b = operand.getObject(row);
                if (a == null || b == null) {
                    return null;
                }
                if (type == String.class) {
                    return a.toString() + b.toString();
                }
                return coerce(((Number) a).doubleValue() + ((Number) b).doubleValue(), type);
            });
        }
    }

    private static final class CompareExpression extends VectorizedExpression {

        private final VectorizedExpression left;
        private final VectorizedExpression right;
        private final CompareOperator operator;

        private CompareExpression(VectorizedExpression left, VectorizedExpression right,
                                  CompareOperator operator) {
            this.left = Objects.requireNonNull(left, "left");
            this.right = Objects.requireNonNull(right, "right");
            this.operator = operator;
        }

        @Override
        public Column evaluate(Batch batch) {
            boolean[] mask = evaluateMask(batch, null);
            return predicateColumn(mask);
        }

        @Override
        public boolean[] evaluateMask(Batch batch, boolean[] active) {
            Column source = left.evaluate(batch);
            int size = source.size();
            boolean[] result = new boolean[size];
            Object literal = right instanceof LiteralExpression single ? single.value : null;
            Column operand = literal == null ? right.evaluate(batch) : null;

            if (source instanceof IntColumn ints) {
                int threshold = literal == null ? 0 : ((Number) coerce(literal, int.class)).intValue();
                int[] values = new int[size];
                int[] rows = new int[size];
                int count = gather(ints.values(), source, active, size, values, rows);
                boolean[] computed = compare(SimdAccelerator.greaterThan(values, threshold, count),
                        values, threshold, count, true);
                scatter(result, computed, rows, count);
            } else if (source instanceof LongColumn longs) {
                long threshold = literal == null ? 0L : ((Number) coerce(literal, long.class)).longValue();
                long[] values = new long[size];
                int[] rows = new int[size];
                int count = gather(longs.values(), source, active, size, values, rows);
                boolean[] computed = compare(SimdAccelerator.greaterThan(values, threshold, count),
                        values, threshold, count, false);
                scatter(result, computed, rows, count);
            } else if (source instanceof DoubleColumn doubles) {
                double threshold = literal == null ? 0.0d : ((Number) coerce(literal, double.class)).doubleValue();
                double[] values = new double[size];
                int[] rows = new int[size];
                int count = gather(doubles.values(), source, active, size, values, rows);
                boolean[] computed = compare(SimdAccelerator.greaterThan(values, threshold, count),
                        values, threshold, count, false);
                scatter(result, computed, rows, count);
            } else {
                for (int row = 0; row < size; row++) {
                    if (!isActive(active, row) || source.isNull(row)) {
                        continue;
                    }
                    Object a = source.getObject(row);
                    Object b = literal != null ? literal : operand.getObject(row);
                    if (a == null || b == null) {
                        continue;
                    }
                    int cmp = a instanceof Number && b instanceof Number
                            ? Double.compare(((Number) a).doubleValue(), ((Number) b).doubleValue())
                            : a.toString().compareTo(b.toString());
                    result[row] = matches(cmp);
                }
            }
            return result;
        }

        private boolean matches(int comparison) {
            return switch (operator) {
                case GREATER_THAN -> comparison > 0;
                case LESS_THAN -> comparison < 0;
                case EQUALS -> comparison == 0;
            };
        }

        private static int gather(int[] values, Column source, boolean[] active, int size,
                                  int[] out, int[] rows) {
            int count = 0;
            for (int row = 0; row < size; row++) {
                if (isActive(active, row) && !source.isNull(row)) {
                    out[count] = values[row];
                    rows[count] = row;
                    count++;
                }
            }
            return count;
        }

        private static int gather(long[] values, Column source, boolean[] active, int size,
                                  long[] out, int[] rows) {
            int count = 0;
            for (int row = 0; row < size; row++) {
                if (isActive(active, row) && !source.isNull(row)) {
                    out[count] = values[row];
                    rows[count] = row;
                    count++;
                }
            }
            return count;
        }

        private static int gather(double[] values, Column source, boolean[] active, int size,
                                  double[] out, int[] rows) {
            int count = 0;
            for (int row = 0; row < size; row++) {
                if (isActive(active, row) && !source.isNull(row)) {
                    out[count] = values[row];
                    rows[count] = row;
                    count++;
                }
            }
            return count;
        }

        private boolean[] compare(boolean[] greater, int[] values, int threshold, int count,
                                  boolean isInt) {
            return switch (operator) {
                case GREATER_THAN -> greater;
                case LESS_THAN -> {
                    int[] negated = new int[count];
                    for (int i = 0; i < count; i++) {
                        negated[i] = -values[i];
                    }
                    yield SimdAccelerator.greaterThan(negated, -threshold, count);
                }
                case EQUALS -> {
                    boolean[] equal = new boolean[count];
                    for (int i = 0; i < count; i++) {
                        equal[i] = values[i] == threshold;
                    }
                    yield equal;
                }
            };
        }

        private boolean[] compare(boolean[] greater, long[] values, long threshold, int count,
                                  boolean unused) {
            return switch (operator) {
                case GREATER_THAN -> greater;
                case LESS_THAN -> {
                    long[] negated = new long[count];
                    for (int i = 0; i < count; i++) {
                        negated[i] = -values[i];
                    }
                    yield SimdAccelerator.greaterThan(negated, -threshold, count);
                }
                case EQUALS -> {
                    boolean[] equal = new boolean[count];
                    for (int i = 0; i < count; i++) {
                        equal[i] = values[i] == threshold;
                    }
                    yield equal;
                }
            };
        }

        private boolean[] compare(boolean[] greater, double[] values, double threshold, int count,
                                  boolean unused) {
            return switch (operator) {
                case GREATER_THAN -> greater;
                case LESS_THAN -> {
                    double[] negated = new double[count];
                    for (int i = 0; i < count; i++) {
                        negated[i] = -values[i];
                    }
                    yield SimdAccelerator.greaterThan(negated, -threshold, count);
                }
                case EQUALS -> {
                    boolean[] equal = new boolean[count];
                    for (int i = 0; i < count; i++) {
                        equal[i] = values[i] == threshold;
                    }
                    yield equal;
                }
            };
        }

        private static void scatter(boolean[] result, boolean[] computed, int[] rows, int count) {
            for (int i = 0; i < count; i++) {
                result[rows[i]] = computed[i];
            }
        }
    }

    private static final class LowerExpression extends VectorizedExpression {

        private final VectorizedExpression operand;

        private LowerExpression(VectorizedExpression operand) {
            this.operand = Objects.requireNonNull(operand, "operand");
        }

        @Override
        public Column evaluate(Batch batch) {
            Column source = operand.evaluate(batch);
            int size = source.size();
            return fill("lower", String.class, size, row -> {
                Object value = source.getObject(row);
                return value == null ? null : value.toString().toLowerCase(Locale.ROOT);
            });
        }
    }

    private static final class BooleanExpression extends VectorizedExpression {

        private final VectorizedExpression left;
        private final VectorizedExpression right;
        private final boolean isAnd;

        private BooleanExpression(VectorizedExpression left, VectorizedExpression right, boolean isAnd) {
            this.left = Objects.requireNonNull(left, "left");
            this.right = Objects.requireNonNull(right, "right");
            this.isAnd = isAnd;
        }

        @Override
        public Column evaluate(Batch batch) {
            return predicateColumn(evaluateMask(batch, null));
        }

        @Override
        public boolean[] evaluateMask(Batch batch, boolean[] active) {
            boolean[] leftMask = left.evaluateMask(batch, active);
            int size = leftMask.length;
            boolean[] rightActive = new boolean[size];
            for (int row = 0; row < size; row++) {
                boolean pending = isAnd ? leftMask[row] : !leftMask[row];
                rightActive[row] = isActive(active, row) && pending;
            }
            boolean[] rightMask = right.evaluateMask(batch, rightActive);
            boolean[] result = new boolean[size];
            for (int row = 0; row < size; row++) {
                result[row] = isAnd ? leftMask[row] && rightMask[row] : leftMask[row] || rightMask[row];
                if (!isActive(active, row)) {
                    result[row] = false;
                }
            }
            return result;
        }
    }

    private static Column predicateColumn(boolean[] mask) {
        Column result = new IntColumn("predicate", mask.length);
        for (boolean match : mask) {
            result.append(match ? 1 : null);
        }
        return result;
    }
}
