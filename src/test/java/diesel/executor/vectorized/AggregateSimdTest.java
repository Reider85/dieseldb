package diesel.executor.vectorized;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.parallel.ResourceLock;

@Tag("perf")
@Isolated
@ResourceLock(SimdAccelerator.VECTOR_DISABLED_PROP)
class AggregateSimdTest {

    private static final int ROWS = 10_000_000;

    @AfterEach
    void restoreFlag() {
        System.clearProperty(SimdAccelerator.VECTOR_DISABLED_PROP);
    }

    @Test
    void simdSumMinMaxAgreeWithScalarOnTenMillionRows() {
        assumeTrue(SimdAccelerator.isAvailable(), "jdk.incubator.vector is not resolved");
        int[] ints = new int[ROWS];
        long[] longs = new long[ROWS];
        double[] doubles = new double[ROWS];
        for (int i = 0; i < ROWS; i++) {
            ints[i] = i % 1_000 - 500;
            longs[i] = i % 1_000L;
            doubles[i] = (i % 1_000) / 7.0d;
        }

        System.clearProperty(SimdAccelerator.VECTOR_DISABLED_PROP);
        SimdAccelerator.resetCounters();
        long vectorIntSum = SimdAccelerator.sumInt(ints, ROWS);
        int vectorIntMin = SimdAccelerator.minInt(ints, ROWS);
        int vectorIntMax = SimdAccelerator.maxInt(ints, ROWS);
        long vectorLongSum = SimdAccelerator.sumLong(longs, ROWS);
        double vectorDoubleSum = SimdAccelerator.sumDouble(doubles, ROWS);
        assertTrue(SimdAccelerator.vectorCalls() >= 5, "SIMD reductions must actually run");

        System.setProperty(SimdAccelerator.VECTOR_DISABLED_PROP, "true");
        long scalarIntSum = SimdAccelerator.sumInt(ints, ROWS);
        int scalarIntMin = SimdAccelerator.minInt(ints, ROWS);
        int scalarIntMax = SimdAccelerator.maxInt(ints, ROWS);
        long scalarLongSum = SimdAccelerator.sumLong(longs, ROWS);
        double scalarDoubleSum = SimdAccelerator.sumDouble(doubles, ROWS);
        assertTrue(SimdAccelerator.scalarCalls() >= 5, "Scalar fallback must actually run");

        assertEquals(scalarIntSum, vectorIntSum);
        assertEquals(scalarIntMin, vectorIntMin);
        assertEquals(scalarIntMax, vectorIntMax);
        assertEquals(scalarLongSum, vectorLongSum);
        assertEquals(scalarDoubleSum, vectorDoubleSum, Math.abs(scalarDoubleSum) * 1e-12);
    }

    @Test
    void vectorSumIsNotSlowerThanScalarByMoreThanNoise() {
        assumeTrue(SimdAccelerator.isAvailable(), "jdk.incubator.vector is not resolved");
        int[] values = new int[ROWS];
        for (int i = 0; i < ROWS; i++) {
            values[i] = i % 100;
        }

        long vectorNanos = Long.MAX_VALUE;
        for (int round = 0; round < 3; round++) {
            System.clearProperty(SimdAccelerator.VECTOR_DISABLED_PROP);
            long start = System.nanoTime();
            SimdAccelerator.sumInt(values, ROWS);
            vectorNanos = Math.min(vectorNanos, System.nanoTime() - start);
        }
        long scalarNanos = Long.MAX_VALUE;
        for (int round = 0; round < 3; round++) {
            System.setProperty(SimdAccelerator.VECTOR_DISABLED_PROP, "true");
            long start = System.nanoTime();
            SimdAccelerator.sumInt(values, ROWS);
            scalarNanos = Math.min(scalarNanos, System.nanoTime() - start);
        }

        System.clearProperty(SimdAccelerator.VECTOR_DISABLED_PROP);
        assertTrue(vectorNanos <= Math.max(scalarNanos * 10, 100_000_000L),
                "vector=" + vectorNanos + " ns, scalar=" + scalarNanos + " ns");
    }
}
