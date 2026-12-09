package diesel.executor.vectorized;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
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
class SimdTest {

    private static final int ROWS = 1_000_000;

    @AfterEach
    void restoreFlag() {
        System.clearProperty(SimdAccelerator.VECTOR_DISABLED_PROP);
    }

    @Test
    void simdKernelsProduceTheSameResultsAsScalarKernels() {
        assumeTrue(SimdAccelerator.isAvailable(), "jdk.incubator.vector is not resolved");
        int[] ints = new int[ROWS];
        long[] longs = new long[ROWS];
        double[] doubles = new double[ROWS];
        for (int i = 0; i < ROWS; i++) {
            ints[i] = i - ROWS / 2;
            longs[i] = i - ROWS / 2L;
            doubles[i] = i / 7.0d;
        }

        System.clearProperty(SimdAccelerator.VECTOR_DISABLED_PROP);
        SimdAccelerator.resetCounters();
        int[] vectorInts = SimdAccelerator.addConstant(ints, 3, ROWS);
        long[] vectorLongs = SimdAccelerator.addConstant(longs, 3L, ROWS);
        double[] vectorDoubles = SimdAccelerator.addConstant(doubles, 0.25d, ROWS);
        boolean[] vectorMask = SimdAccelerator.greaterThan(ints, 0, ROWS);
        assertTrue(SimdAccelerator.vectorCalls() >= 4,
                "SIMD kernels must actually run on a supported CPU");

        System.setProperty(SimdAccelerator.VECTOR_DISABLED_PROP, "true");
        int[] scalarInts = SimdAccelerator.addConstant(ints, 3, ROWS);
        long[] scalarLongs = SimdAccelerator.addConstant(longs, 3L, ROWS);
        double[] scalarDoubles = SimdAccelerator.addConstant(doubles, 0.25d, ROWS);
        boolean[] scalarMask = SimdAccelerator.greaterThan(ints, 0, ROWS);
        assertTrue(SimdAccelerator.scalarCalls() >= 4);

        assertArrayEquals(scalarInts, vectorInts);
        assertArrayEquals(scalarLongs, vectorLongs);
        assertArrayEquals(scalarDoubles, vectorDoubles);
        assertArrayEquals(scalarMask, vectorMask);
        assertEquals(499_999, vectorMask.length - countFalse(vectorMask));
    }

    @Test
    void maskKernelsAgreeWithScalarLogic() {
        assumeTrue(SimdAccelerator.isAvailable(), "jdk.incubator.vector is not resolved");
        boolean[] left = new boolean[ROWS];
        boolean[] right = new boolean[ROWS];
        for (int i = 0; i < ROWS; i++) {
            left[i] = i % 3 == 0;
            right[i] = i % 5 == 0;
        }
        boolean[] vectorAnd = SimdAccelerator.andMasks(left, right, ROWS);
        boolean[] vectorOr = SimdAccelerator.orMasks(left, right, ROWS);

        System.setProperty(SimdAccelerator.VECTOR_DISABLED_PROP, "true");
        boolean[] scalarAnd = SimdAccelerator.andMasks(left, right, ROWS);
        boolean[] scalarOr = SimdAccelerator.orMasks(left, right, ROWS);

        assertArrayEquals(scalarAnd, vectorAnd);
        assertArrayEquals(scalarOr, vectorOr);
    }

    @Test
    void simdAddIsNotSlowerThanScalarByMoreThanNoise() {
        assumeTrue(SimdAccelerator.isAvailable(), "jdk.incubator.vector is not resolved");
        int[] values = new int[ROWS];
        for (int i = 0; i < ROWS; i++) {
            values[i] = i;
        }

        long vectorNanos = Long.MAX_VALUE;
        for (int round = 0; round < 3; round++) {
            System.clearProperty(SimdAccelerator.VECTOR_DISABLED_PROP);
            long start = System.nanoTime();
            SimdAccelerator.addConstant(values, 1, ROWS);
            vectorNanos = Math.min(vectorNanos, System.nanoTime() - start);
        }

        long scalarNanos = Long.MAX_VALUE;
        for (int round = 0; round < 3; round++) {
            System.setProperty(SimdAccelerator.VECTOR_DISABLED_PROP, "true");
            long start = System.nanoTime();
            SimdAccelerator.addConstant(values, 1, ROWS);
            scalarNanos = Math.min(scalarNanos, System.nanoTime() - start);
        }

        System.clearProperty(SimdAccelerator.VECTOR_DISABLED_PROP);
        assertTrue(vectorNanos <= Math.max(scalarNanos * 10, 100_000_000L),
                "vector=" + vectorNanos + " ns, scalar=" + scalarNanos + " ns");
    }

    private static int countFalse(boolean[] values) {
        int count = 0;
        for (boolean value : values) {
            if (!value) {
                count++;
            }
        }
        return count;
    }
}
