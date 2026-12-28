package diesel.executor.vectorized;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Batch-at-a-time SUM/AVG/COUNT/MIN/MAX. Non-grouped aggregation gathers the
 * non-null values of each batch into a contiguous array and reduces them with
 * the SIMD kernels in {@link SimdAccelerator}; grouped aggregation accumulates
 * incrementally per row through {@link VectorizedGroupBy}. Both paths keep SQL
 * NULL semantics: empty/all-null inputs yield {@code null} except COUNT, which
 * yields {@code 0L}.
 */
public record VectorizedAggregate(List<Spec> specs) {


    private static final String UNCHECKED_WARNING = "unchecked";
    private static final String UNSUPPORTED_AGGREGATE_PREFIX = "Unsupported aggregate function: ";

    /** One requested aggregate: function name, source column (null for COUNT(*)) and output column name. */
    public static final class Spec {
        public final String function;
        public final String column;
        public final String alias;

        public Spec(String function, String column, String alias) {
            this.function = Objects.requireNonNull(function, "function").toUpperCase(java.util.Locale.ROOT);
            this.column = column;
            this.alias = alias != null ? alias : defaultAlias(function, column);
        }

        private static String defaultAlias(String function, String column) {
            return function + "(" + (column != null ? column : "*") + ")";
        }
    }public VectorizedAggregate {
        if (specs == null || specs.isEmpty()) {
            throw new IllegalArgumentException("At least one aggregate spec is required");
        }
        specs = List.copyOf(specs);
    }

    /** Aggregates one batch into a single-row batch. */
    public Batch apply(Batch batch) {
        return apply(List.of(batch).iterator());
    }

    /** Streams all batches into a single-row batch without materializing their rows. */
    public Batch apply(Iterator<Batch> batches) {
        Accumulator[] accumulators = new Accumulator[specs.size()];
        for (int i = 0; i < specs.size(); i++) {
            accumulators[i] = new Accumulator(specs.get(i));
        }
        while (batches.hasNext()) {
            Batch batch = batches.next();
            for (Accumulator accumulator : accumulators) {
                accumulator.consume(batch);
            }
        }
        return resultBatch(accumulators);
    }

    static Accumulator[] newAccumulators(List<Spec> specs) {
        Accumulator[] accumulators = new Accumulator[specs.size()];
        for (int i = 0; i < specs.size(); i++) {
            accumulators[i] = new Accumulator(specs.get(i));
        }
        return accumulators;
    }

    static Batch resultBatch(Accumulator[] accumulators) {
        List<String> names = new ArrayList<>(accumulators.length);
        Map<String, Class<?>> types = new LinkedHashMap<>();
        Map<String, Object> row = new LinkedHashMap<>();
        for (Accumulator accumulator : accumulators) {
            Spec spec = accumulator.spec;
            names.add(spec.alias);
            types.put(spec.alias, accumulator.resultType());
            row.put(spec.alias, accumulator.result());
        }
        Batch result = new Batch(1, names, types);
        result.addRow(row);
        return result;
    }

    /** Package-private accumulator shared with {@link VectorizedGroupBy}. */
    static final class Accumulator {

        private static final String COUNT = "COUNT";
        private static final String SUM = "SUM";
        private static final String AVG = "AVG";
        private static final String MIN = "MIN";
        private static final String MAX = "MAX";

        final Spec spec;
        private Class<?> valueType;
        private boolean floating;
        private long valueCount;
        private long longTotal;
        private double doubleTotal;
        private Comparable<Object> minimum;
        private Comparable<Object> maximum;

        Accumulator(Spec spec) {
            this.spec = spec;
        }

        Class<?> resultType() {
            return switch (spec.function) {
                case COUNT -> long.class;
                case AVG -> double.class;
                case SUM -> sumResultType();
                default -> defaultResultType();
            };
        }

        private Class<?> sumResultType() {
            return floating ? double.class : long.class;
        }

        private Class<?> defaultResultType() {
            return valueType == null ? double.class : valueType;
        }

        Object result() {
            if (spec.function.equals(COUNT)) {
                return valueCount;
            }
            if (valueCount == 0) {
                return null;
            }
            return nonEmptyResult();
        }

        private Object nonEmptyResult() {
            return switch (spec.function) {
                case SUM -> sumResult();
                case AVG -> avgResult();
                case MIN -> minimum;
                case MAX -> maximum;
                default -> throw new IllegalArgumentException(UNSUPPORTED_AGGREGATE_PREFIX + spec.function);
            };
        }

        private Object sumResult() {
            return floating ? Double.valueOf(doubleTotal) : Long.valueOf(longTotal);
        }

        private Object avgResult() {
            return Double.valueOf(floating ? doubleTotal / valueCount : (double) longTotal / valueCount);
        }

        BigDecimal sumAsDecimal() {
            if (valueCount == 0) {
                return null;
            }
            return BigDecimal.valueOf(floating ? doubleTotal : longTotal);
        }

        BigDecimal avgAsDecimal() {
            if (valueCount == 0) {
                return null;
            }
            return BigDecimal.valueOf(floating ? doubleTotal / valueCount : (double) longTotal / valueCount);
        }

        void consume(Batch batch) {
            if (spec.column == null) {
                if (spec.function.equals(COUNT)) {
                    valueCount += batch.rowCount();
                }
                return;
            }
            Column column = batch.column(spec.column);
            if (column instanceof IntColumn ints) {
                consumeInts(ints);
            } else if (column instanceof LongColumn longs) {
                consumeLongs(longs);
            } else if (column instanceof DoubleColumn doubles) {
                consumeDoubles(doubles);
            } else {
                consumeGeneric(batch);
            }
        }

        private void consumeInts(IntColumn ints) {
            int[] gathered = new int[ints.size()];
            int n = 0;
            for (int row = 0; row < ints.size(); row++) {
                if (!ints.isNull(row)) {
                    gathered[n++] = ints.get(row);
                }
            }
            remember(int.class, n);
            if (n > 0) {
                accumulateInts(gathered, n);
            }
        }

        private void accumulateInts(int[] gathered, int n) {
            switch (spec.function) {
                case COUNT -> valueCount += n;
                case SUM, AVG -> {
                    longTotal += SimdAccelerator.sumInt(gathered, n);
                    valueCount += n;
                }
                case MIN -> updateMin(SimdAccelerator.minInt(gathered, n));
                case MAX -> updateMax(SimdAccelerator.maxInt(gathered, n));
                default -> throw new IllegalArgumentException(UNSUPPORTED_AGGREGATE_PREFIX + spec.function);
            }
        }

        private void consumeLongs(LongColumn longs) {
            long[] gathered = new long[longs.size()];
            int n = 0;
            for (int row = 0; row < longs.size(); row++) {
                if (!longs.isNull(row)) {
                    gathered[n++] = longs.get(row);
                }
            }
            remember(long.class, n);
            if (n > 0) {
                accumulateLongs(gathered, n);
            }
        }

        private void accumulateLongs(long[] gathered, int n) {
            switch (spec.function) {
                case COUNT -> valueCount += n;
                case SUM, AVG -> {
                    longTotal += SimdAccelerator.sumLong(gathered, n);
                    valueCount += n;
                }
                case MIN -> updateMin(SimdAccelerator.minLong(gathered, n));
                case MAX -> updateMax(SimdAccelerator.maxLong(gathered, n));
                default -> throw new IllegalArgumentException(UNSUPPORTED_AGGREGATE_PREFIX + spec.function);
            }
        }

        private void consumeDoubles(DoubleColumn doubles) {
            double[] gathered = new double[doubles.size()];
            int n = 0;
            for (int row = 0; row < doubles.size(); row++) {
                if (!doubles.isNull(row)) {
                    gathered[n++] = doubles.get(row);
                }
            }
            remember(double.class, n);
            if (n > 0) {
                floating = true;
                accumulateDoubles(gathered, n);
            }
        }

        private void accumulateDoubles(double[] gathered, int n) {
            switch (spec.function) {
                case COUNT -> valueCount += n;
                case SUM, AVG -> {
                    doubleTotal += SimdAccelerator.sumDouble(gathered, n);
                    valueCount += n;
                }
                case MIN -> updateMin(SimdAccelerator.minDouble(gathered, n));
                case MAX -> updateMax(SimdAccelerator.maxDouble(gathered, n));
                default -> throw new IllegalArgumentException(UNSUPPORTED_AGGREGATE_PREFIX + spec.function);
            }
        }

        private void consumeGeneric(Batch batch) {
            for (int row = 0; row < batch.rowCount(); row++) {
                consumeRow(batch, row);
            }
        }

        void consumeRow(Batch batch, int row) {
            if (spec.column == null) {
                if (spec.function.equals(COUNT)) {
                    valueCount++;
                }
                return;
            }
            Object value = batch.column(spec.column).getObject(row);
            if (value == null) {
                return;
            }
            if (value instanceof Number number) {
                consumeNumber(number);
            } else if (consumeComparable(value)) {
                return;
            } else if (spec.function.equals(COUNT)) {
                valueCount++;
            }
        }

        private void consumeNumber(Number number) {
            remember(numericType(number), 1);
            switch (spec.function) {
                case COUNT -> valueCount++;
                case SUM, AVG -> accumulateNumber(number);
                case MIN -> updateMin(number);
                case MAX -> updateMax(number);
                default -> throw new IllegalArgumentException(UNSUPPORTED_AGGREGATE_PREFIX + spec.function);
            }
        }

        private static Class<?> numericType(Number number) {
            if (number instanceof Double || number instanceof Float) {
                return double.class;
            }
            if (number instanceof Long) {
                return long.class;
            }
            return int.class;
        }

        private void accumulateNumber(Number number) {
            if (floating) {
                doubleTotal += number.doubleValue();
            } else {
                longTotal += number.longValue();
            }
            valueCount++;
        }

        private boolean consumeComparable(Object value) {
            if (!(value instanceof Comparable<?> comparable)
                    || !(spec.function.equals(MIN) || spec.function.equals(MAX))) {
                return false;
            }
            remember(String.class, 1);
            @SuppressWarnings(UNCHECKED_WARNING)
            Comparable<Object> candidate = (Comparable<Object>) comparable;
            if (spec.function.equals(MIN)) {
                updateMin(candidate);
            } else {
                updateMax(candidate);
            }
            return true;
        }

        private void remember(Class<?> type, int seen) {
            if (valueType == null && seen > 0) {
                valueType = type;
                floating = type == double.class;
            }
        }

        private void updateMin(Object candidate) {
            @SuppressWarnings(UNCHECKED_WARNING)
            Comparable<Object> value = (Comparable<Object>) candidate;
            if (minimum == null || compare(value, minimum) < 0) {
                minimum = value;
            }
            valueCount++;
        }

        private void updateMax(Object candidate) {
            @SuppressWarnings(UNCHECKED_WARNING)
            Comparable<Object> value = (Comparable<Object>) candidate;
            if (maximum == null || compare(value, maximum) > 0) {
                maximum = value;
            }
            valueCount++;
        }

        private static int compare(Comparable<Object> left, Comparable<Object> right) {
            if (left instanceof Number a && right instanceof Number b) {
                return Double.compare(a.doubleValue(), b.doubleValue());
            }
            return left.compareTo(right);
        }
    }
}
