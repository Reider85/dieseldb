package diesel;

import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import jdk.incubator.vector.IntVector;
import jdk.incubator.vector.LongVector;
import jdk.incubator.vector.DoubleVector;
import jdk.incubator.vector.VectorSpecies;

/**
 * SIMD-vectorized implementations of aggregate functions using Java Vector API.
 * This class provides high-performance aggregate operations for primitive numeric arrays.
 * The implementation uses Java Vector API (jdk.incubator.vector) for SIMD operations.
 * 
 * For non-numeric types or edge cases, fallback to scalar implementations is provided.
 * When jdk.incubator.vector is not resolved (TESTS-15: profiles without
 * --add-modules=jdk.incubator.vector), every kernel falls back to a scalar loop.
 */
public class AggregateFunctions {
    
    private static final Logger LOGGER = LoggerFactory.getLogger(AggregateFunctions.class);
    /**
     * TESTS-15: SIMD kernels are only usable when jdk.incubator.vector is part of
     * the boot module layer (surefire argLine passes --add-modules in the
     * perf, large, timing-quick, storage and flaky profiles). When the flag is absent
     * the class must still initialize, so no species field may live here - they
     * are all inside {@link VectorKernels}, which is linked lazily.
     */
    private static final boolean MODULE_VECTOR =
        ModuleLayer.boot().findModule("jdk.incubator.vector").isPresent();

    /** Test-only escape hatch: forces the scalar path even when the module is present. */
    static final String VECTOR_DISABLED_PROP = "diesel.aggregate.vector.disabled";

    private AggregateFunctions() {
        // Utility class
    }

    /**
     * Whether the SIMD fast path runs for the current call: the module must be
     * resolved AND the test override must not force the scalar path. Read per
     * call (cheap - only aggregate evaluation hits it, never per row) so a test
     * can toggle the property after class initialization.
     */
    static boolean useVector() {
        return MODULE_VECTOR && !Boolean.getBoolean(VECTOR_DISABLED_PROP);
    }
    
    /**
     * SIMD-vectorized sum for int arrays.
     * @param values input values
     * @return sum of all values
     */
    public static long sumInt(List<? extends Number> values) {
        if (values.isEmpty()) {
            return 0L;
        }
        
        // Convert to primitive array
        int[] intArray = new int[values.size()];
        for (int i = 0; i < values.size(); i++) {
            Number value = values.get(i);
            if (value != null) {
                intArray[i] = value.intValue();
            }
        }
        
        return vectorSumInt(intArray);
    }
    
    /**
     * SIMD-vectorized sum for long arrays.
     * @param values input values
     * @return sum of all values
     */
    public static long sumLong(List<? extends Number> values) {
        if (values.isEmpty()) {
            return 0L;
        }
        
        long[] longArray = new long[values.size()];
        for (int i = 0; i < values.size(); i++) {
            Number value = values.get(i);
            if (value != null) {
                longArray[i] = value.longValue();
            }
        }
        
        return vectorSumLong(longArray);
    }
    
    /**
     * SIMD-vectorized sum for float arrays.
     * @param values input values
     * @return sum of all values
     */
    public static double sumFloat(List<? extends Number> values) {
        if (values.isEmpty()) {
            return 0.0;
        }
        
        float[] floatArray = new float[values.size()];
        for (int i = 0; i < values.size(); i++) {
            Number value = values.get(i);
            if (value != null) {
                floatArray[i] = value.floatValue();
            }
        }
        
        return vectorSumFloat(floatArray);
    }
    
    /**
     * SIMD-vectorized sum for double arrays.
     * @param values input values
     * @return sum of all values
     */
    public static double sumDouble(List<? extends Number> values) {
        if (values.isEmpty()) {
            return 0.0;
        }
        
        double[] doubleArray = new double[values.size()];
        for (int i = 0; i < values.size(); i++) {
            Number value = values.get(i);
            if (value != null) {
                doubleArray[i] = value.doubleValue();
            }
        }
        
        return vectorSumDouble(doubleArray);
    }
    
    /**
     * SIMD-vectorized average for numeric values.
     * @param values input values
     * @return average of all values, or null if empty
     */
    public static Double average(List<? extends Number> values) {
        if (values.isEmpty()) {
            return null;
        }
        
        // Count non-null values
        int count = 0;
        for (Number value : values) {
            if (value != null) {
                count++;
            }
        }
        
        if (count == 0) {
            return null;
        }
        
        // Determine type and compute sum
        Number firstValue = null;
        for (Number value : values) {
            if (value != null) {
                firstValue = value;
                break;
            }
        }
        
        if (firstValue instanceof Integer || firstValue instanceof Short || firstValue instanceof Byte) {
            long sum = sumInt(values);
            return (double) sum / count;
        } else if (firstValue instanceof Long) {
            long sum = sumLong(values);
            return (double) sum / count;
        } else if (firstValue instanceof Float) {
            double sum = sumFloat(values);
            return sum / count;
        } else if (firstValue instanceof Double) {
            double sum = sumDouble(values);
            return sum / count;
        } else {
            // Fallback to scalar
            return averageScalar(values);
        }
    }
    
    /**
     * SIMD-vectorized count of non-null values.
     * @param values input values
     * @return count of non-null values
     */
    public static long count(List<?> values) {
        if (values.isEmpty()) {
            return 0L;
        }
        
        // For SIMD counting, we'd typically use a vector to count valid values
        // However, since we're working with object references, we'll use a hybrid approach
        // Convert to boolean array (true for non-null) and then count
        boolean[] validFlags = new boolean[values.size()];
        for (int i = 0; i < values.size(); i++) {
            validFlags[i] = values.get(i) != null;
        }
        
        return vectorCount(validFlags);
    }
    
    /**
     * SIMD-vectorized min for int arrays.
     * @param values input values
     * @return minimum value, or null if empty
     */
    public static Integer minInt(List<? extends Number> values) {
        if (values.isEmpty()) {
            return null;
        }
        
        int min = Integer.MAX_VALUE;
        boolean foundAny = false;
        
        for (Number value : values) {
            if (value != null) {
                int intValue = value.intValue();
                if (intValue < min) {
                    min = intValue;
                }
                foundAny = true;
            }
        }
        
        return foundAny ? min : null;
    }
    
    /**
     * SIMD-vectorized max for int arrays.
     * @param values input values
     * @return maximum value, or null if empty
     */
    public static Integer maxInt(List<? extends Number> values) {
        if (values.isEmpty()) {
            return null;
        }
        
        int max = Integer.MIN_VALUE;
        boolean foundAny = false;
        
        for (Number value : values) {
            if (value != null) {
                int intValue = value.intValue();
                if (intValue > max) {
                    max = intValue;
                }
                foundAny = true;
            }
        }
        
        return foundAny ? max : null;
    }
    
    /**
     * Scalar fallback for average computation.
     */
    private static Double averageScalar(List<? extends Number> values) {
        double sum = 0.0;
        int count = 0;
        
        for (Number value : values) {
            if (value != null) {
                sum += value.doubleValue();
                count++;
            }
        }
        
        return count == 0 ? null : sum / count;
    }
    
    /**
     * TESTS-15 dispatch: SIMD kernel when jdk.incubator.vector is available,
     * scalar loop otherwise (profiles without --add-modules).
     */
    private static long vectorSumInt(int[] array) {
        return useVector() ? VectorKernels.vectorSumInt(array) : scalarSumInt(array);
    }
    
    /**
     * TESTS-15 dispatch: SIMD kernel when jdk.incubator.vector is available,
     * scalar loop otherwise (profiles without --add-modules).
     */
    private static long vectorSumLong(long[] array) {
        return useVector() ? VectorKernels.vectorSumLong(array) : scalarSumLong(array);
    }
    
    /**
     * TESTS-15 dispatch: SIMD kernel when jdk.incubator.vector is available,
     * scalar loop otherwise (profiles without --add-modules).
     */
    private static double vectorSumFloat(float[] array) {
        return useVector() ? VectorKernels.vectorSumFloat(array) : scalarSumFloat(array);
    }
    
    /**
     * TESTS-15 dispatch: SIMD kernel when jdk.incubator.vector is available,
     * scalar loop otherwise (profiles without --add-modules).
     */
    private static double vectorSumDouble(double[] array) {
        return useVector() ? VectorKernels.vectorSumDouble(array) : scalarSumDouble(array);
    }
    
    /**
     * Vectorized count implementation for boolean array.
     */
    private static long vectorCount(boolean[] array) {
        int n = array.length;
        if (n == 0) {
            return 0L;
        }
        
        long count = 0;
        for (boolean value : array) {
            if (value) {
                count++;
            }
        }
        
        return count;
    }
    
    /**
     * Benchmark method to compare scalar vs vectorized performance.
     * @param arraySize size of test arrays
     * @param iterations number of iterations
     */
    public static void benchmark(int arraySize, int iterations) {
        if (!useVector()) {
            LOGGER.info("=== Aggregate Functions Benchmark skipped: jdk.incubator.vector unavailable ===");
            return;
        }
        LOGGER.info("=== Aggregate Functions Benchmark ===");
        LOGGER.info(String.format("Array size: %d, Iterations: %d", arraySize, iterations));
        
        // Create test data
        int[] intArray = new int[arraySize];
        long[] longArray = new long[arraySize];
        float[] floatArray = new float[arraySize];
        double[] doubleArray = new double[arraySize];
        
        for (int i = 0; i < arraySize; i++) {
            intArray[i] = i;
            longArray[i] = i;
            floatArray[i] = i;
            doubleArray[i] = i;
        }
        
        // Warm up
        for (int i = 0; i < 10; i++) {
            vectorSumInt(intArray);
            vectorSumLong(longArray);
            vectorSumFloat(floatArray);
            vectorSumDouble(doubleArray);
        }
        
        // Benchmark int sum
        long start = System.nanoTime();
        for (int i = 0; i < iterations; i++) {
            vectorSumInt(intArray);
        }
        long vectorIntTime = System.nanoTime() - start;
        
        start = System.nanoTime();
        for (int i = 0; i < iterations; i++) {
            scalarSumInt(intArray);
        }
        long scalarIntTime = System.nanoTime() - start;
        
        // Benchmark long sum
        start = System.nanoTime();
        for (int i = 0; i < iterations; i++) {
            vectorSumLong(longArray);
        }
        long vectorLongTime = System.nanoTime() - start;
        
        start = System.nanoTime();
        for (int i = 0; i < iterations; i++) {
            scalarSumLong(longArray);
        }
        long scalarLongTime = System.nanoTime() - start;
        
        // Benchmark double sum
        start = System.nanoTime();
        for (int i = 0; i < iterations; i++) {
            vectorSumDouble(doubleArray);
        }
        long vectorDoubleTime = System.nanoTime() - start;
        
        start = System.nanoTime();
        for (int i = 0; i < iterations; i++) {
            scalarSumDouble(doubleArray);
        }
        long scalarDoubleTime = System.nanoTime() - start;
        
        LOGGER.info(String.format("INT SUM - Vector: %dms, Scalar: %d%s%.2fx", 
            vectorIntTime / 1_000_000, scalarIntTime / 1_000_000, ErrorMessages.MS_SPEEDUP, (double)scalarIntTime / vectorIntTime));
        LOGGER.info(String.format("LONG SUM - Vector: %dms, Scalar: %d%s%.2fx", 
            vectorLongTime / 1_000_000, scalarLongTime / 1_000_000, ErrorMessages.MS_SPEEDUP, (double)scalarLongTime / vectorLongTime));
        LOGGER.info(String.format("DOUBLE SUM - Vector: %dms, Scalar: %d%s%.2fx", 
            vectorDoubleTime / 1_000_000, scalarDoubleTime / 1_000_000, ErrorMessages.MS_SPEEDUP, (double)scalarDoubleTime / vectorDoubleTime));
    }
    
    private static long scalarSumInt(int[] array) {
        long sum = 0;
        for (int value : array) {
            sum += value;
        }
        return sum;
    }
    
    private static long scalarSumLong(long[] array) {
        long sum = 0;
        for (long value : array) {
            sum += value;
        }
        return sum;
    }
    
    private static double scalarSumDouble(double[] array) {
        double sum = 0.0;
        for (double value : array) {
            sum += value;
        }
        return sum;
    }

    private static double scalarSumFloat(float[] array) {
        double sum = 0.0;
        for (float value : array) {
            sum += value;
        }
        return sum;
    }

    /**
     * TESTS-15: SIMD kernels, isolated so that this nested class - and with it
     * every constant-pool reference to jdk.incubator.vector - is only loaded and
     * linked when {@link #useVector()} is true, i.e. when the module was resolved
     * via --add-modules at JVM startup. Without the flag the outer class links
     * and initializes normally and every aggregate takes the scalar branch.
     */
    private static final class VectorKernels {

        private static final VectorSpecies<Integer> INT_SPECIES = IntVector.SPECIES_PREFERRED;
        private static final VectorSpecies<Long> LONG_SPECIES = LongVector.SPECIES_PREFERRED;
        private static final VectorSpecies<Double> DOUBLE_SPECIES = DoubleVector.SPECIES_PREFERRED;

        private static final int VECTOR_WIDTH = INT_SPECIES.length();

        private VectorKernels() {
            // Nested kernel holder
        }

        /**
         * Vectorized sum implementation for int array using SIMD.
         */
        private static long vectorSumInt(int[] array) {
            int n = array.length;
            if (n == 0) {
                return 0L;
            }

            long sum = 0;
            int i = 0;

            // SIMD loop using Vector API
            int upperBound = INT_SPECIES.loopBound(n);
            for (; i < upperBound; i += VECTOR_WIDTH) {
                IntVector v = IntVector.fromArray(INT_SPECIES, array, i);
                sum += v.reduceLanes(jdk.incubator.vector.VectorOperators.ADD);
            }

            // Scalar cleanup for remaining elements
            for (; i < n; i++) {
                sum += array[i];
            }

            return sum;
        }

        /**
         * Vectorized sum implementation for long array using SIMD.
         */
        private static long vectorSumLong(long[] array) {
            int n = array.length;
            if (n == 0) {
                return 0L;
            }

            long sum = 0;
            int i = 0;

            // SIMD loop using Vector API
            int upperBound = LONG_SPECIES.loopBound(n);
            for (; i < upperBound; i += LONG_SPECIES.length()) {
                LongVector v = LongVector.fromArray(LONG_SPECIES, array, i);
                sum += v.reduceLanes(jdk.incubator.vector.VectorOperators.ADD);
            }

            // Scalar cleanup for remaining elements
            for (; i < n; i++) {
                sum += array[i];
            }

            return sum;
        }

        /**
         * Vectorized sum implementation for float array using SIMD.
         * Converts to double for precision during summation.
         */
        private static double vectorSumFloat(float[] array) {
            int n = array.length;
            if (n == 0) {
                return 0.0;
            }

            // For float, we'll use double vector for better precision
            // Convert float array to double array
            double[] doubleArray = new double[n];
            for (int i = 0; i < n; i++) {
                doubleArray[i] = array[i];
            }

            return vectorSumDouble(doubleArray);
        }

        /**
         * Vectorized sum implementation for double array using SIMD.
         */
        private static double vectorSumDouble(double[] array) {
            int n = array.length;
            if (n == 0) {
                return 0.0;
            }

            double sum = 0.0;
            int i = 0;

            // SIMD loop using Vector API
            int upperBound = DOUBLE_SPECIES.loopBound(n);
            for (; i < upperBound; i += DOUBLE_SPECIES.length()) {
                DoubleVector v = DoubleVector.fromArray(DOUBLE_SPECIES, array, i);
                sum += v.reduceLanes(jdk.incubator.vector.VectorOperators.ADD);
            }

            // Scalar cleanup for remaining elements
            for (; i < n; i++) {
                sum += array[i];
            }

            return sum;
        }
    }
}