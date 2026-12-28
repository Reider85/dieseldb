package diesel;

import diesel.array.ArrayGinIndex;
import diesel.types.ArrayType;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
@Isolated
class ArrayGinIndexTest {

    @Test
    void millionElementContainmentLookupIsFast() {
        int rows = 1_000_000;
        ArrayGinIndex index = new ArrayGinIndex("VALS");
        List<Object> needle = List.of((Object) "needle", "common");
        List<Object> hay = List.of((Object) "hay", "common");
        List<Object> rare = List.of((Object) "rare", "common");
        for (int i = 0; i < rows; i++) {
            List<Object> value;
            if (i == rows - 1) {
                value = rare;
            } else if (i % 10 == 0) {
                value = needle;
            } else {
                value = hay;
            }
            index.insert(value, i);
        }
        assertEquals(rows, index.indexedRowCount());

        List<Object> probe = List.of((Object) "rare", "common");
        assertEquals(List.of(rows - 1), index.search(new ArrayGinIndex.AllProbe(probe)));
        long started = System.nanoTime();
        for (int i = 0; i < 100; i++) {
            index.search(new ArrayGinIndex.AllProbe(probe));
        }
        long elapsedMillis = (System.nanoTime() - started) / 1_000_000;
        assertTrue(elapsedMillis < 1000, "100 indexed probes took " + elapsedMillis + " ms");
    }

    @Test
    void overlapUsesOrSemantics() {
        ArrayGinIndex index = new ArrayGinIndex("VALS");
        index.insert(ArrayType.parse("{1,2,3}"), 0);
        index.insert(ArrayType.parse("{7,8}"), 1);
        assertEquals(List.of(0), index.search(new ArrayGinIndex.AnyProbe(ArrayType.parse("{3,9}"))));
        assertEquals(List.of(0, 1), index.search(new ArrayGinIndex.AnyProbe(ArrayType.parse("{3,7}"))));
    }

    @Test
    void removalsKeepPostingsConsistent() {
        ArrayGinIndex index = new ArrayGinIndex("VALS");
        index.insert(ArrayType.parse("{1,2}"), 0);
        index.insert(ArrayType.parse("{2,3}"), 1);
        index.remove(ArrayType.parse("{1,2}"), 0);
        assertEquals(List.of(1), index.search(new ArrayGinIndex.AllProbe(ArrayType.parse("{2}"))));
        assertEquals(1, index.indexedRowCount());
    }
}
