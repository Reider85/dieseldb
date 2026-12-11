package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** NULL bitmap is stored separately and is searchable (Prompt4 #135). */
@Tag("index")
class NullBitmapTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE NB_T (ID LONG PRIMARY KEY, STATUS STRING)", null);
        database.executeQuery("CREATE BITMAP INDEX status_idx ON NB_T (STATUS)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    private BitmapIndexAdapter index() {
        return assertInstanceOf(BitmapIndexAdapter.class, database.getTable("NB_T").getIndex("STATUS"));
    }

    private void addRow(long id, String status) {
        Map<String, Object> row = new HashMap<>();
        row.put("ID", id);
        row.put("STATUS", status);
        database.getTable("NB_T").addRow(row);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    private Set<Long> ids(String sql) {
        return select(sql).stream()
                .map(row -> ((Number) row.get("ID")).longValue())
                .collect(Collectors.toSet());
    }

    @Test
    void nullBitmapIsSeparateFromValueBitmaps() {
        addRow(1L, "A");
        addRow(2L, null);
        addRow(3L, "A");
        addRow(4L, null);

        assertEquals(List.of(0, 2), index().bitmap().search("A"));
        assertEquals(List.of(1, 3), index().bitmap().search(null));
        assertEquals(2, index().bitmap().compressedNullBitmap().cardinality());
        assertEquals(2, index().bitmap().compressed("A").cardinality());
        assertEquals(Set.of(2L, 4L), ids("SELECT ID FROM NB_T WHERE STATUS IS NULL"));
        assertEquals(Set.of(1L, 3L), ids("SELECT ID FROM NB_T WHERE STATUS IS NOT NULL"));
    }

    @Test
    void insertsUpdatesAndDeletesMaintainTheNullBitmap() {
        addRow(1L, null);
        addRow(2L, "A");
        assertEquals(List.of(0), index().bitmap().search(null));

        database.executeQuery("UPDATE NB_T SET STATUS = 'A' WHERE ID = 1", null);
        assertEquals(List.of(), index().bitmap().search(null));
        assertEquals(List.of(0, 1), index().bitmap().search("A"));

        database.executeQuery("UPDATE NB_T SET STATUS = NULL WHERE ID = 2", null);
        assertEquals(List.of(1), index().bitmap().search(null));
        assertEquals(List.of(0), index().bitmap().search("A"));

        database.executeQuery("DELETE FROM NB_T WHERE ID = 1", null);
        assertEquals(Set.of(2L), ids("SELECT ID FROM NB_T WHERE STATUS IS NULL"));
        assertEquals(index().bitmap().cardinality(null), index().bitmap().search(null).size());
    }

    @Test
    void bitmapIndexBuiltOnPopulatedTableIncludesNulls() {
        addRow(1L, "A");
        addRow(2L, null);
        addRow(3L, null);
        database.executeQuery("CREATE BITMAP INDEX city_idx ON NB_T (STATUS)", null);

        BitmapIndexAdapter rebuilt = assertInstanceOf(BitmapIndexAdapter.class,
                database.getTable("NB_T").getIndex("STATUS"));
        assertEquals(List.of(1, 2), rebuilt.bitmap().search(null));
        assertEquals(List.of(0), rebuilt.bitmap().search("A"));
        assertTrue(rebuilt.bitmap().compressedNullBitmap().serializedSizeBytes() <= 8);
    }
}
