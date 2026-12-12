package diesel;

import diesel.mvcc.VisibilityMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt4 #138: COMMIT/ABORT keep the per-table visibility map in sync. */
@Tag("index")
public class VisibilityMapUpdateTest {

    private Database db;

    @AfterEach
    void tearDown() {
        if (db != null) {
            db.close();
            db = null;
        }
    }

    private Database open(Path tempDir) {
        db = new Database(tempDir.toString());
        db.executeQuery("CREATE TABLE VM_T (ID LONG PRIMARY KEY, VAL STRING)", null);
        db.executeQuery("INSERT INTO VM_T (ID, VAL) VALUES (1, 'a')", null);
        return db;
    }

    private UUID begin(String isolation) {
        String result = (String) db.executeQuery(
                "BEGIN TRANSACTION ISOLATION LEVEL " + isolation, null);
        return UUID.fromString(result.substring("Transaction started: ".length()));
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql, UUID tx) {
        return (List<Map<String, Object>>) db.executeQuery(sql, tx);
    }

    private VisibilityMap map() {
        VisibilityMap map = db.getTable("VM_T").getVisibilityMap();
        assertNotNull(map);
        return map;
    }

    @Test
    void insertWithinTransactionMarksPagePendingAndCommitClearsIt(@TempDir Path tempDir) {
        open(tempDir);
        VisibilityMap map = map();
        assertEquals(0, map.pendingPageCount());

        UUID tx = begin("READ COMMITTED");
        db.executeQuery("INSERT INTO VM_T (ID, VAL) VALUES (2, 'b')", tx);
        assertEquals(1, map.pendingPageCount(), "uncommitted INSERT must mark its page pending");
        assertFalse(map.isVisibleToReader(1, Long.MAX_VALUE));

        db.executeQuery("COMMIT", tx);
        assertEquals(0, map.pendingPageCount(), "COMMIT must make the page all-committed");
        assertTrue(map.maxCommitCsn(0) > 0, "COMMIT must advance the page CSN");
        assertTrue(map.isVisibleToReader(1, Long.MAX_VALUE));
    }

    @Test
    void rollbackClearsPendingPages(@TempDir Path tempDir) {
        open(tempDir);
        VisibilityMap map = map();
        long csnBefore = map.maxCommitCsn(0);

        UUID tx = begin("READ COMMITTED");
        db.executeQuery("UPDATE VM_T SET VAL = 'changed' WHERE ID = 1", tx);
        assertEquals(1, map.pendingPageCount(), "uncommitted UPDATE must mark its page pending");

        db.executeQuery("ROLLBACK", tx);
        assertEquals(0, map.pendingPageCount(), "ROLLBACK must clear pending flags");
        assertEquals(csnBefore, map.maxCommitCsn(0), "ABORT must not record a new commit CSN");
    }

    @Test
    void updateAndDeleteWithinTransactionMarkPendingAndCommitClears(@TempDir Path tempDir) {
        open(tempDir);
        db.executeQuery("INSERT INTO VM_T (ID, VAL) VALUES (2, 'b')", null);
        VisibilityMap map = map();

        UUID tx = begin("READ COMMITTED");
        db.executeQuery("UPDATE VM_T SET VAL = 'c' WHERE ID = 1", tx);
        db.executeQuery("DELETE FROM VM_T WHERE ID = 2", tx);
        assertEquals(1, map.pendingPageCount());

        db.executeQuery("COMMIT", tx);
        assertEquals(0, map.pendingPageCount());
        assertTrue(map.maxCommitCsn(0) > 0);
    }

    @Test
    void oldSnapshotStillSeesPreCommitValuesWithFastPathEnabled(@TempDir Path tempDir) {
        open(tempDir);
        UUID oldSnapshot = begin("REPEATABLE READ");
        assertEquals("a", select("SELECT VAL FROM VM_T WHERE ID = 1", oldSnapshot).get(0).get("VAL"));

        UUID writer = begin("READ COMMITTED");
        db.executeQuery("UPDATE VM_T SET VAL = 'b' WHERE ID = 1", writer);
        db.executeQuery("COMMIT", writer);

        assertTrue(map().maxCommitCsn(0) > 0, "writer commit advanced the page CSN");
        assertEquals("a", select("SELECT VAL FROM VM_T WHERE ID = 1", oldSnapshot).get(0).get("VAL"),
                "a snapshot older than the page CSN must still see the pre-image");
        db.executeQuery("ROLLBACK", oldSnapshot);
    }
}
