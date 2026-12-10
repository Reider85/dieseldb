package diesel.executor.parallel;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("query")
class GatherNodeTest {

    @Test
    void gathersPartsInRangeOrderWithoutDuplicates() {
        List<List<String>> parts = List.of(
                List.of("a", "b"), List.of(), List.of("c"), List.of("d", "e"));
        assertEquals(List.of("a", "b", "c", "d", "e"), GatherNode.gather(parts));
    }

    @Test
    void gathersRowsWithoutMutatingThem() {
        Map<String, Object> first = Map.of("ID", 1);
        Map<String, Object> second = Map.of("ID", 2);
        List<Map<String, Object>> gathered = GatherNode.gather(
                List.of(List.of(first), List.of(), List.of(second)));
        assertEquals(List.of(first, second), gathered);
        assertEquals(Map.of("ID", 1), first);
        assertEquals(Map.of("ID", 2), second);
    }

    @Test
    void emptyAndNullPartsAreIgnored() {
        assertEquals(List.of(), GatherNode.gather(List.of()));
        assertEquals(List.of("x"), GatherNode.gather(Arrays.asList(null, List.of(), List.of("x"))));
    }
}
