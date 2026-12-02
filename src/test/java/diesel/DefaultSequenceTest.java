package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Tag("query")
class DefaultSequenceTest {
    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void nextvalBySequenceNameAdvancesAcrossInserts() {
        database.executeQuery("CREATE TABLE DS1 (id LONG PRIMARY KEY, code LONG DEFAULT NEXTVAL(ds_seq),"
                + " seq_col LONG SEQUENCE(ds_seq 1 1))", null);
        database.executeQuery("INSERT INTO DS1 (id, seq_col) VALUES (1, 100)", null);
        database.executeQuery("INSERT INTO DS1 (id, seq_col) VALUES (2, 101)", null);
        assertEquals(1L, code("DS1", 1));
        assertEquals(2L, code("DS1", 2));
    }

    @Test
    void nextvalByColumnNameIsResolved() {
        database.executeQuery("CREATE TABLE DS2 (id LONG PRIMARY KEY, code LONG DEFAULT NEXTVAL(seq_col),"
                + " seq_col LONG SEQUENCE(ds2_seq 5 2))", null);
        database.executeQuery("INSERT INTO DS2 (id, seq_col) VALUES (1, 100)", null);
        assertEquals(5L, code("DS2", 1));
    }

    @Test
    void unknownSequenceFailsOnInsert() {
        database.executeQuery("CREATE TABLE DS3 (id LONG PRIMARY KEY, code LONG DEFAULT NEXTVAL(missing_seq))", null);
        assertThrows(IllegalArgumentException.class,
                () -> database.executeQuery("INSERT INTO DS3 (id) VALUES (1)", null));
    }

    private long code(String table, long id) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT code FROM " + table + " WHERE id = " + id, null);
        return ((Number) rows.get(0).get("code")).longValue();
    }
}
