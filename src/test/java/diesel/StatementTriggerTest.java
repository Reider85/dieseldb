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
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class StatementTriggerTest {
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

    private static String bulkInserts(String table, int rows) {
        StringBuilder sql = new StringBuilder("INSERT INTO ").append(table).append(" (id) VALUES ");
        for (int i = 1; i <= rows; i++) {
            if (i > 1) {
                sql.append(',');
            }
            sql.append('(').append(i).append(')');
        }
        return sql.toString();
    }

    @Test
    void deleteOfThousandRowsFiresStatementTriggerExactlyOnce() {
        execute("CREATE TABLE TRG_STMT_AUDIT (id LONG PRIMARY KEY, event STRING, "
                + "table_name STRING, affected_rows LONG, literal STRING)");
        execute("CREATE TABLE TRG_STMT_DEL (id LONG PRIMARY KEY)");
        execute(bulkInserts("TRG_STMT_DEL", 1000));
        execute("CREATE TRIGGER trg_stmt_del AFTER DELETE ON TRG_STMT_DEL FOR EACH STATEMENT "
                + "EXECUTE INSERT INTO TRG_STMT_AUDIT "
                + "(id, event, table_name, affected_rows, literal) "
                + "VALUES (1, TRIGGER_EVENT, TRIGGER_TABLE, AFFECTED_ROWS, 'TRIGGER_EVENT')");

        execute("DELETE FROM TRG_STMT_DEL");

        List<Map<String, Object>> audit = select("SELECT * FROM TRG_STMT_AUDIT");
        assertEquals(1, audit.size());
        assertEquals("DELETE", audit.get(0).get("event"));
        assertEquals("TRG_STMT_DEL", audit.get(0).get("table_name"));
        assertEquals(1000L, audit.get(0).get("affected_rows"));
        assertEquals("TRIGGER_EVENT", audit.get(0).get("literal"));
    }

    @Test
    void beforeDeleteStatementIsAllowedAndTriggersAreOrderedByPriority() {
        execute("CREATE TABLE TRG_STMT_ORDER_AUDIT (id LONG PRIMARY KEY, note STRING, "
                + "event STRING, affected_rows LONG)");
        execute("CREATE TABLE TRG_STMT_ORDER_SRC (id LONG PRIMARY KEY)");
        execute("INSERT INTO TRG_STMT_ORDER_SRC (id) VALUES (1), (2), (3)");
        execute("CREATE TRIGGER trg_low BEFORE DELETE ON TRG_STMT_ORDER_SRC "
                + "FOR EACH STATEMENT PRIORITY 1 EXECUTE INSERT INTO TRG_STMT_ORDER_AUDIT "
                + "(id, note, event, affected_rows) VALUES (2, 'low', TRIGGER_EVENT, AFFECTED_ROWS)");
        execute("CREATE TRIGGER trg_high BEFORE DELETE ON TRG_STMT_ORDER_SRC "
                + "FOR EACH STATEMENT PRIORITY 10 EXECUTE INSERT INTO TRG_STMT_ORDER_AUDIT "
                + "(id, note, event, affected_rows) VALUES (1, 'high', TRIGGER_EVENT, AFFECTED_ROWS)");

        execute("DELETE FROM TRG_STMT_ORDER_SRC");

        List<Map<String, Object>> audit = select("SELECT * FROM TRG_STMT_ORDER_AUDIT");
        assertEquals(2, audit.size());
        assertEquals("high", audit.get(0).get("note"));
        assertEquals("low", audit.get(1).get("note"));
        assertEquals("DELETE", audit.get(0).get("event"));
        assertEquals(0L, audit.get(0).get("affected_rows"));
        assertEquals(0, select("SELECT id FROM TRG_STMT_ORDER_SRC").size());
    }

    @Test
    void rowAndStatementTriggersFireAtTheirOwnGranularity() {
        execute("CREATE TABLE TRG_MIXED_AUDIT (id LONG PRIMARY KEY, note STRING, affected_rows LONG)");
        execute("CREATE TABLE TRG_MIXED_SRC (id LONG PRIMARY KEY)");
        execute("CREATE TRIGGER trg_mixed_row AFTER DELETE ON TRG_MIXED_SRC FOR EACH ROW "
                + "EXECUTE INSERT INTO TRG_MIXED_AUDIT (id, note, affected_rows) "
                + "VALUES (OLD.id, 'row', 1)");
        execute("CREATE TRIGGER trg_mixed_stmt AFTER DELETE ON TRG_MIXED_SRC FOR EACH STATEMENT "
                + "EXECUTE INSERT INTO TRG_MIXED_AUDIT (id, note, affected_rows) "
                + "VALUES (100, 'statement', AFFECTED_ROWS)");
        execute("INSERT INTO TRG_MIXED_SRC (id) VALUES (1), (2), (3)");

        execute("DELETE FROM TRG_MIXED_SRC");

        assertEquals(4, select("SELECT id FROM TRG_MIXED_AUDIT").size());
        assertEquals(3, select("SELECT id FROM TRG_MIXED_AUDIT WHERE note = 'row'").size());
        Map<String, Object> statementAudit = select("SELECT * FROM TRG_MIXED_AUDIT WHERE id = 100").get(0);
        assertEquals("statement", statementAudit.get("note"));
        assertEquals(3L, statementAudit.get("affected_rows"));
    }

    @Test
    void statementTriggerSurvivesRestartAndDrop() {
        execute("CREATE TABLE TRG_STMT_PERSIST_AUDIT (id LONG PRIMARY KEY, event STRING)");
        execute("CREATE TABLE TRG_STMT_PERSIST_SRC (id LONG PRIMARY KEY)");
        execute("CREATE TRIGGER trg_stmt_persist AFTER DELETE ON TRG_STMT_PERSIST_SRC "
                + "FOR EACH STATEMENT PRIORITY 7 EXECUTE INSERT INTO TRG_STMT_PERSIST_AUDIT "
                + "(id, event) VALUES (1, TRIGGER_EVENT)");
        execute("INSERT INTO TRG_STMT_PERSIST_SRC (id) VALUES (1), (2)");
        database.close();
        database = new Database(tempDir.toString());

        execute("DELETE FROM TRG_STMT_PERSIST_SRC WHERE id = 1");
        assertEquals(1, select("SELECT id FROM TRG_STMT_PERSIST_AUDIT").size());

        execute("DROP TRIGGER trg_stmt_persist");
        execute("DELETE FROM TRG_STMT_PERSIST_SRC");
        assertEquals(1, select("SELECT id FROM TRG_STMT_PERSIST_AUDIT").size());
    }

    @Test
    void statementTriggerRejectsRowReferences() {
        execute("CREATE TABLE TRG_STMT_REJECT (id LONG PRIMARY KEY)");
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> execute("CREATE TRIGGER trg_reject AFTER DELETE ON TRG_STMT_REJECT "
                        + "FOR EACH STATEMENT EXECUTE INSERT INTO TRG_STMT_REJECT (id) "
                        + "VALUES (OLD.id)"));
        assertTrue(error.getMessage().contains("cannot reference OLD or NEW"));
    }
}
