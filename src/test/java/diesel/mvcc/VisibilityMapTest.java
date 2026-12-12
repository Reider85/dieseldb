package diesel.mvcc;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt4 #138: logical-page visibility map semantics. */
@Tag("index")
public class VisibilityMapTest {

    @Test
    void pagesAreLogicalBlocksOfRawRowIndexes() {
        VisibilityMap map = new VisibilityMap("T", 4, true);
        assertEquals(0, map.pageOf(0));
        assertEquals(0, map.pageOf(3));
        assertEquals(1, map.pageOf(4));
        assertEquals(4, map.getRowsPerPage());
        assertTrue(map.isEnabled());
    }

    @Test
    void pendingPagesAreNeverReportedVisible() {
        VisibilityMap map = new VisibilityMap("T", 4, true);
        assertTrue(map.isVisibleToReader(1, Long.MAX_VALUE));

        map.markPending(1);
        assertFalse(map.isVisibleToReader(1, Long.MAX_VALUE));
        assertEquals(1, map.pendingPageCount());

        map.markCommitted(1, 7L);
        assertEquals(0, map.pendingPageCount());
        assertEquals(7L, map.maxCommitCsn(0));
    }

    @Test
    void commitCsnIsComparedWithReaderSnapshot() {
        VisibilityMap map = new VisibilityMap("T", 4, true);
        map.markCommitted(2, 10L);
        assertFalse(map.isVisibleToReader(2, 9L), "commit after snapshot must take the slow path");
        assertTrue(map.isVisibleToReader(2, 10L), "inclusive snapshot boundary");
        assertTrue(map.isVisibleToReader(2, Long.MAX_VALUE), "auto-commit snapshot");
    }

    @Test
    void abortClearsPendingWithoutRecordingACommit() {
        VisibilityMap map = new VisibilityMap("T", 4, true);
        map.markPending(6);
        assertFalse(map.isVisibleToReader(6, Long.MAX_VALUE));
        map.markAborted(6);
        assertEquals(0, map.pendingPageCount());
        assertEquals(0L, map.maxCommitCsn(1));
        assertTrue(map.isVisibleToReader(6, Long.MAX_VALUE));
    }

    @Test
    void resetAndCopyAreIndependent() {
        VisibilityMap map = new VisibilityMap("T", 4, true);
        map.markCommitted(1, 5L);
        map.markPending(9);
        VisibilityMap copy = map.copy();
        assertNotSame(map, copy);
        assertEquals(5L, copy.maxCommitCsn(0));
        assertEquals(1, copy.pendingPageCount());

        copy.reset();
        assertEquals(0L, copy.maxCommitCsn(0));
        assertEquals(0, copy.pendingPageCount());
        assertEquals(5L, map.maxCommitCsn(0));
        assertEquals(1, map.pendingPageCount());
    }

    @Test
    void disabledMapAlwaysTakesTheSlowPath() {
        VisibilityMap map = new VisibilityMap("T", 4, false);
        map.markPending(1);
        map.markCommitted(1, 1L);
        assertEquals(0, map.pendingPageCount());
        assertFalse(map.isVisibleToReader(1, Long.MAX_VALUE));
    }
}
