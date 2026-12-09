package diesel.executor.vectorized;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

@Tag("perf")
@Isolated
class ColumnarLayoutTest {

    @Test
    void columnsUseOneContiguousArrayPerType() {
        IntColumn ints = new IntColumn("I", 1024);
        LongColumn longs = new LongColumn("L", 1024);
        DoubleColumn doubles = new DoubleColumn("D", 1024);
        StringColumn strings = new StringColumn("S", 1024);

        int[] intArray = ints.values();
        long[] longArray = longs.values();
        double[] doubleArray = doubles.values();
        String[] stringArray = strings.values();
        assertTrue(ints.backingArray() instanceof int[]);
        assertTrue(longs.backingArray() instanceof long[]);
        assertTrue(doubles.backingArray() instanceof double[]);
        assertTrue(strings.backingArray() instanceof String[]);

        for (int i = 0; i < 1024; i++) {
            ints.append(i);
            longs.append(i * 2L);
            doubles.append(i * 0.5d);
            strings.append("v" + i);
        }
        assertSame(intArray, ints.backingArray());
        assertSame(longArray, longs.backingArray());
        assertSame(doubleArray, doubles.backingArray());
        assertSame(stringArray, strings.backingArray());
        assertEquals(1023, ints.get(1023));
        assertEquals(2046L, longs.get(1023));
        assertEquals(511.5d, doubles.get(1023));
        assertEquals("v1023", strings.get(1023));
    }

    @Test
    void sequentialColumnAccessIsFastAndCorrect() {
        int size = 1_000_000;
        DoubleColumn column = new DoubleColumn("D", size);
        for (int i = 0; i < size; i++) {
            column.append(i * 0.25d);
        }
        double[] values = column.values();

        long start = System.nanoTime();
        double sum = 0.0d;
        for (int i = 0; i < size; i++) {
            sum += values[i];
        }
        long elapsedMs = (System.nanoTime() - start) / 1_000_000L;

        assertEquals((size - 1) * (size / 2.0d) * 0.25d, sum, 1.0d);
        assertTrue(elapsedMs < 30_000, "sequential scan of 1M doubles took " + elapsedMs + " ms");
    }
}
