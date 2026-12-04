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
class BulkInsertStatementTriggerTest {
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

    private void execute(String sql) {
        database.executeQuery(sql, null);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    private static String bulkInserts(int rows) {
        StringBuilder sql = new StringBuilder("INSERT INTO TRG_BULK_SRC (id) VALUES ");
        for (int i = 1; i <= rows; i++) {
            if (i > 1) {
                sql.append(',');
            }
            sql.append('(').append(i).append(')');
        }
        return sql.toString();
    }

    @Test
    void bulkInsertOfThousandRowsFiresStatementTriggerOnce() {
        execute("CREATE TABLE TRG_BULK_AUDIT (id LONG PRIMARY KEY, event STRING, "
                + "table_name STRING, affected_rows LONG)");
        execute("CREATE TABLE TRG_BULK_SRC (id LONG PRIMARY KEY)");
        execute("CREATE TRIGGER trg_bulk_insert AFTER INSERT ON TRG_BULK_SRC FOR EACH STATEMENT "
                + "EXECUTE INSERT INTO TRG_BULK_AUDIT "
                + "(id, event, table_name, affected_rows) "
                + "VALUES (1, TRIGGER_EVENT, TRIGGER_TABLE, AFFECTED_ROWS)");

        execute(bulkInserts(1000));

        List<Map<String, Object>> audit = select("SELECT * FROM TRG_BULK_AUDIT");
        assertEquals(1, audit.size());
        assertEquals("INSERT", audit.get(0).get("event"));
        assertEquals("TRG_BULK_SRC", audit.get(0).get("table_name"));
        assertEquals(1000L, audit.get(0).get("affected_rows"));
        assertEquals(1000, select("SELECT id FROM TRG_BULK_SRC").size());
    }

    @Test
    void insertSelectFiresStatementTriggerOnce() {
        execute("CREATE TABLE TRG_SEL_AUDIT (id LONG PRIMARY KEY, affected_rows LONG)");
        execute("CREATE TABLE TRG_SEL_FROM (id LONG PRIMARY KEY)");
        execute("CREATE TABLE TRG_SEL_SRC (id LONG PRIMARY KEY)");
        execute("INSERT INTO TRG_SEL_FROM (id) VALUES (1), (2), (3), (4), (5)");
        execute("CREATE TRIGGER trg_sel_insert AFTER INSERT ON TRG_SEL_SRC FOR EACH STATEMENT "
                + "EXECUTE INSERT INTO TRG_SEL_AUDIT (id, affected_rows) "
                + "VALUES (1, AFFECTED_ROWS)");

        execute("INSERT INTO TRG_SEL_SRC (id) SELECT id FROM TRG_SEL_FROM");

        assertEquals(1, select("SELECT id FROM TRG_SEL_AUDIT").size());
        assertEquals(5L, select("SELECT affected_rows FROM TRG_SEL_AUDIT").get(0).get("affected_rows"));
        assertEquals(5, select("SELECT id FROM TRG_SEL_SRC").size());
    }

    @Test
    void failingBeforeStatementBodyAbortsTheWholeInsert() {
        execute("CREATE TABLE TRG_BULK_ABORT (id LONG PRIMARY KEY)");
        execute("CREATE TRIGGER trg_bulk_abort BEFORE INSERT ON TRG_BULK_ABORT "
                + "FOR EACH STATEMENT EXECUTE INSERT INTO TRG_DOES_NOT_EXIST (id) VALUES (1)");

        assertThrows(RuntimeException.class,
                () -> execute("INSERT INTO TRG_BULK_ABORT (id) VALUES (1), (2), (3)"));
        assertEquals(0, select("SELECT id FROM TRG_BULK_ABORT").size());
    }
}
