package diesel.executor.vectorized;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * SIMD kernels for vectorized expressions, with a scalar fallback when the
 * jdk.incubator.vector module is not resolved at JVM startup.
 *
 * All references to the Vector API live in the lazily linked nested class
 * {@link VectorKernels}: profiles without {@code --add-modules=jdk.incubator.vector}
 * (fast, core, all) must still be able to load this class and run the scalar
 * branch, exactly like diesel.AggregateFunctions does.
 */
public final class SimdAccelerator {

    /** Test-only escape hatch: forces the scalar path even when SIMD is available. */
    public static final String VECTOR_DISABLED_PROP = "diesel.vectorized.simd.disabled";

    private static final boolean MODULE_VECTOR =
            ModuleLayer.boot().findModule("jdk.incubator.vector").isPresent();

    static final AtomicInteger VECTOR_CALLS = new AtomicInteger();
    static final AtomicInteger SCALAR_CALLS = new AtomicInteger();

    private SimdAccelerator() {
    }

    /** Whether the SIMD fast path can run for the current call. */
    public static boolean isAvailable() {
        return MODULE_VECTOR && !Boolean.getBoolean(VECTOR_DISABLED_PROP);
    }

    static void resetCounters() {
        VECTOR_CALLS.set(0);
        SCALAR_CALLS.set(0);
    }

    static int vectorCalls() {
        return VECTOR_CALLS.get();
    }

    static int scalarCalls() {
        return SCALAR_CALLS.get();
    }

    private static int length(int[] src, int n) {
        return Math.min(Math.max(n, 0), src.length);
    }

    private static int length(long[] src, int n) {
        return Math.min(Math.max(n, 0), src.length);
    }

    private static int length(double[] src, int n) {
        return Math.min(Math.max(n, 0), src.length);
    }

    public static int[] addConstant(int[] src, int delta, int n) {
        int size = length(src, n);
        int[] out = new int[size];
        if (isAvailable()) {
            VECTOR_CALLS.incrementAndGet();
            VectorKernels.addConstant(src, delta, size, out);
        } else {
            SCALAR_CALLS.incrementAndGet();
            for (int i = 0; i < size; i++) {
                out[i] = src[i] + delta;
            }
        }
        return out;
    }

    public static long[] addConstant(long[] src, long delta, int n) {
        int size = length(src, n);
        long[] out = new long[size];
        if (isAvailable()) {
            VECTOR_CALLS.incrementAndGet();
            VectorKernels.addConstant(src, delta, size, out);
        } else {
            SCALAR_CALLS.incrementAndGet();
            for (int i = 0; i < size; i++) {
                out[i] = src[i] + delta;
            }
        }
        return out;
    }

    public static double[] addConstant(double[] src, double delta, int n) {
        int size = length(src, n);
        double[] out = new double[size];
        if (isAvailable()) {
            VECTOR_CALLS.incrementAndGet();
            VectorKernels.addConstant(src, delta, size, out);
        } else {
            SCALAR_CALLS.incrementAndGet();
            for (int i = 0; i < size; i++) {
                out[i] = src[i] + delta;
            }
        }
        return out;
    }

    public static boolean[] greaterThan(int[] src, int threshold, int n) {
        int size = length(src, n);
        boolean[] out = new boolean[size];
        if (isAvailable()) {
            VECTOR_CALLS.incrementAndGet();
            VectorKernels.greaterThan(src, threshold, size, out);
        } else {
            SCALAR_CALLS.incrementAndGet();
            for (int i = 0; i < size; i++) {
                out[i] = src[i] > threshold;
            }
        }
        return out;
    }

    public static boolean[] greaterThan(long[] src, long threshold, int n) {
        int size = length(src, n);
        boolean[] out = new boolean[size];
        if (isAvailable()) {
            VECTOR_CALLS.incrementAndGet();
            VectorKernels.greaterThan(src, threshold, size, out);
        } else {
            SCALAR_CALLS.incrementAndGet();
            for (int i = 0; i < size; i++) {
                out[i] = src[i] > threshold;
            }
        }
        return out;
    }

    public static boolean[] greaterThan(double[] src, double threshold, int n) {
        int size = length(src, n);
        boolean[] out = new boolean[size];
        if (isAvailable()) {
            VECTOR_CALLS.incrementAndGet();
            VectorKernels.greaterThan(src, threshold, size, out);
        } else {
            SCALAR_CALLS.incrementAndGet();
            for (int i = 0; i < size; i++) {
                out[i] = src[i] > threshold;
            }
        }
        return out;
    }

    public static boolean[] andMasks(boolean[] left, boolean[] right, int n) {
        int size = Math.min(Math.max(n, 0), Math.min(left.length, right.length));
        boolean[] out = new boolean[size];
        if (isAvailable()) {
            VECTOR_CALLS.incrementAndGet();
            VectorKernels.andMasks(left, right, size, out);
        } else {
            SCALAR_CALLS.incrementAndGet();
            for (int i = 0; i < size; i++) {
                out[i] = left[i] && right[i];
            }
        }
        return out;
    }

    public static boolean[] orMasks(boolean[] left, boolean[] right, int n) {
        int size = Math.min(Math.max(n, 0), Math.min(left.length, right.length));
        boolean[] out = new boolean[size];
        if (isAvailable()) {
            VECTOR_CALLS.incrementAndGet();
            VectorKernels.orMasks(left, right, size, out);
        } else {
            SCALAR_CALLS.incrementAndGet();
            for (int i = 0; i < size; i++) {
                out[i] = left[i] || right[i];
            }
        }
        return out;
    }

    /**
     * Every Vector API type reference is confined here, so the outer class
     * initializes normally without the module and never links these symbols.
     */
    private static final class VectorKernels {

        private static final jdk.incubator.vector.VectorSpecies<Integer> INT_SPECIES =
                jdk.incubator.vector.IntVector.SPECIES_PREFERRED;
        private static final jdk.incubator.vector.VectorSpecies<Long> LONG_SPECIES =
                jdk.incubator.vector.LongVector.SPECIES_PREFERRED;
        private static final jdk.incubator.vector.VectorSpecies<Double> DOUBLE_SPECIES =
                jdk.incubator.vector.DoubleVector.SPECIES_PREFERRED;

        private VectorKernels() {
        }

        static void addConstant(int[] src, int delta, int n, int[] out) {
            int upper = INT_SPECIES.loopBound(n);
            int i = 0;
            for (; i < upper; i += INT_SPECIES.length()) {
                jdk.incubator.vector.IntVector.fromArray(INT_SPECIES, src, i)
                        .add(delta).intoArray(out, i);
            }
            for (; i < n; i++) {
                out[i] = src[i] + delta;
            }
        }

        static void addConstant(long[] src, long delta, int n, long[] out) {
            int upper = LONG_SPECIES.loopBound(n);
            int i = 0;
            for (; i < upper; i += LONG_SPECIES.length()) {
                jdk.incubator.vector.LongVector.fromArray(LONG_SPECIES, src, i)
                        .add(delta).intoArray(out, i);
            }
            for (; i < n; i++) {
                out[i] = src[i] + delta;
            }
        }

        static void addConstant(double[] src, double delta, int n, double[] out) {
            int upper = DOUBLE_SPECIES.loopBound(n);
            int i = 0;
            for (; i < upper; i += DOUBLE_SPECIES.length()) {
                jdk.incubator.vector.DoubleVector.fromArray(DOUBLE_SPECIES, src, i)
                        .add(delta).intoArray(out, i);
            }
            for (; i < n; i++) {
                out[i] = src[i] + delta;
            }
        }

        static void greaterThan(int[] src, int threshold, int n, boolean[] out) {
            int upper = INT_SPECIES.loopBound(n);
            int i = 0;
            for (; i < upper; i += INT_SPECIES.length()) {
                var mask = jdk.incubator.vector.IntVector.fromArray(INT_SPECIES, src, i)
                        .compare(jdk.incubator.vector.VectorOperators.GT, threshold);
                for (int lane = 0; lane < INT_SPECIES.length(); lane++) {
                    out[i + lane] = mask.laneIsSet(lane);
                }
            }
            for (; i < n; i++) {
                out[i] = src[i] > threshold;
            }
        }

        static void greaterThan(long[] src, long threshold, int n, boolean[] out) {
            int upper = LONG_SPECIES.loopBound(n);
            int i = 0;
            for (; i < upper; i += LONG_SPECIES.length()) {
                var mask = jdk.incubator.vector.LongVector.fromArray(LONG_SPECIES, src, i)
                        .compare(jdk.incubator.vector.VectorOperators.GT, threshold);
                for (int lane = 0; lane < LONG_SPECIES.length(); lane++) {
                    out[i + lane] = mask.laneIsSet(lane);
                }
            }
            for (; i < n; i++) {
                out[i] = src[i] > threshold;
            }
        }

        static void greaterThan(double[] src, double threshold, int n, boolean[] out) {
            int upper = DOUBLE_SPECIES.loopBound(n);
            int i = 0;
            for (; i < upper; i += DOUBLE_SPECIES.length()) {
                var mask = jdk.incubator.vector.DoubleVector.fromArray(DOUBLE_SPECIES, src, i)
                        .compare(jdk.incubator.vector.VectorOperators.GT, threshold);
                for (int lane = 0; lane < DOUBLE_SPECIES.length(); lane++) {
                    out[i + lane] = mask.laneIsSet(lane);
                }
            }
            for (; i < n; i++) {
                out[i] = src[i] > threshold;
            }
        }

        static void andMasks(boolean[] left, boolean[] right, int n, boolean[] out) {
            int upper = INT_SPECIES.loopBound(n);
            int i = 0;
            for (; i < upper; i += INT_SPECIES.length()) {
                var mask = jdk.incubator.vector.VectorMask.fromArray(INT_SPECIES, left, i)
                        .and(jdk.incubator.vector.VectorMask.fromArray(INT_SPECIES, right, i));
                for (int lane = 0; lane < INT_SPECIES.length(); lane++) {
                    out[i + lane] = mask.laneIsSet(lane);
                }
            }
            for (; i < n; i++) {
                out[i] = left[i] && right[i];
            }
        }

        static void orMasks(boolean[] left, boolean[] right, int n, boolean[] out) {
            int upper = INT_SPECIES.loopBound(n);
            int i = 0;
            for (; i < upper; i += INT_SPECIES.length()) {
                var mask = jdk.incubator.vector.VectorMask.fromArray(INT_SPECIES, left, i)
                        .or(jdk.incubator.vector.VectorMask.fromArray(INT_SPECIES, right, i));
                for (int lane = 0; lane < INT_SPECIES.length(); lane++) {
                    out[i + lane] = mask.laneIsSet(lane);
                }
            }
            for (; i < n; i++) {
                out[i] = left[i] || right[i];
            }
        }
    }
}
