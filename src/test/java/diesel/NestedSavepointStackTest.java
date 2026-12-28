package diesel;

import diesel.concurrency.NestedSavepointStack;
import diesel.concurrency.SavepointManager;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

@Tag("concurrency")
class NestedSavepointStackTest {

    @Test
    void replacementDoesNotLeaveStaleSnapshots() {
        var manager = new SavepointManager();
        manager.createSavepoint("B", Map.of("table", Set.of(1)), Map.of());
        manager.createSavepoint("S", Map.of("table", Set.of(2)), Map.of());
        var replacement = manager.createSavepoint("s", Map.of("table", Set.of(3)), Map.of());

        assertEquals(replacement, manager.findSavepoint("S").orElseThrow());
        assertEquals(Map.of("table", Set.of(3)), replacement.getModifiedSnapshot());
        assertEquals(java.util.List.of(replacement), manager.releaseSavepoint("S"));
        assertTrue(manager.rollbackToSavepoint("B").getInvalidated().isEmpty());
    }

    @Test
    void replacingTheNewestSavepointDoesNotGrowStackOrUseStaleParent() {
        var stack = new NestedSavepointStack();
        var parent = stack.push("B", Map.of(), Map.of());
        for (int i = 0; i < 32; i++) {
            var replacement = stack.push("S", Map.of("table", Set.of(i)), Map.of());
            assertEquals(2, stack.size());
            assertEquals(parent.getSequence(), replacement.getParentSequence());
        }
        assertEquals(2, stack.release("B").size());
        assertTrue(stack.isEmpty());
    }

    @Test
    void replacingAnAncestorPreservesDescendantsAndTheirHierarchy() {
        var stack = new NestedSavepointStack();
        var root = stack.push("A", Map.of(), Map.of());
        stack.push("S", Map.of(), Map.of());
        var child = stack.push("B", Map.of("table", Set.of(7)), Map.of("table", Set.of(9)));
        var replacement = stack.push("S", Map.of("table", Set.of(8)), Map.of());

        var retained = stack.findByName("B").orElseThrow();
        assertEquals(child.getSequence(), retained.getSequence());
        assertEquals(child.getModifiedSnapshot(), retained.getModifiedSnapshot());
        assertEquals(child.getDeletedSnapshot(), retained.getDeletedSnapshot());
        assertEquals(root.getSequence(), retained.getParentSequence());
        assertEquals(retained.getSequence(), replacement.getParentSequence());
        assertEquals(3, stack.size());
        assertEquals(java.util.List.of(replacement), stack.rollbackTo("B").getInvalidated());
        assertEquals(2, stack.release("A").size());
        assertTrue(stack.isEmpty());
    }
}
