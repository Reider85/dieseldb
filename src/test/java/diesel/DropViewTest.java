package diesel;

import diesel.view.ViewNotFoundException;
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
class DropViewTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE DV_SRC (ID LONG PRIMARY KEY, NAME STRING)");
        execute("INSERT INTO DV_SRC (ID, NAME) VALUES (1, 'a')");
        execute("CREATE VIEW DV_V AS SELECT ID FROM DV_SRC");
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

    @Test
    void dropViewRemovesDefinitionAndSourceTableStays() {
        assertEquals(1, select("SELECT * FROM DV_V").size());
        execute("DROP VIEW DV_V");
        assertThrows(ViewNotFoundException.class, () -> select("SELECT * FROM DV_V"));
        assertEquals(1, select("SELECT * FROM DV_SRC").size());
        assertEquals(0, select("SELECT * FROM DIESEL_VIEWS WHERE VIEW_NAME = 'DV_V'").size());
    }

    @Test
    void droppingUnknownViewFailsUnlessIfExistsIsSpecified() {
        assertThrows(ViewNotFoundException.class, () -> execute("DROP VIEW DV_MISSING"));
        execute("DROP VIEW IF EXISTS DV_MISSING");
    }

    @Test
    void droppedViewIsNotRestoredOnRestart() {
        execute("DROP VIEW DV_V");
        database.close();
        database = new Database(tempDir.toString());
        assertEquals(0, select("SELECT * FROM DIESEL_VIEWS").size());
        assertThrows(DieselException.class, () -> select("SELECT * FROM DV_V"));
    }

    @Test
    void recreateViewAfterDropAllowsSelectAgain() {
        execute("DROP VIEW DV_V");
        execute("CREATE VIEW DV_V AS SELECT NAME FROM DV_SRC");
        assertEquals(1, select("SELECT * FROM DV_V").size());
    }
}
