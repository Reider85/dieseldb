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
class DropTableCascadeTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE DTC_SRC (ID LONG PRIMARY KEY)");
        execute("INSERT INTO DTC_SRC (ID) VALUES (1)");
        execute("CREATE VIEW DTC_V AS SELECT ID FROM DTC_SRC");
        execute("CREATE VIEW DTC_NESTED AS SELECT ID FROM DTC_V");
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
    void cascadeDropsDependentViewsAndTheTable() {
        execute("DROP TABLE DTC_SRC CASCADE");
        assertThrows(ViewNotFoundException.class, () -> select("SELECT * FROM DTC_V"));
        assertThrows(ViewNotFoundException.class, () -> select("SELECT * FROM DTC_NESTED"));
        assertThrows(DieselException.class, () -> select("SELECT * FROM DTC_SRC"));
        assertEquals(0, select("SELECT * FROM DIESEL_VIEWS").size());
    }

    @Test
    void cascadeViewRemovalSurvivesRestart() {
        execute("DROP TABLE DTC_SRC CASCADE");
        database.close();
        database = new Database(tempDir.toString());
        assertEquals(0, select("SELECT * FROM DIESEL_VIEWS").size());
        assertThrows(DieselException.class, () -> select("SELECT * FROM DTC_V"));
    }

    @Test
    void cascadeWithoutDependentViewsDropsOnlyTheTable() {
        execute("CREATE TABLE DTC_OTHER (ID LONG PRIMARY KEY)");
        execute("DROP TABLE DTC_OTHER CASCADE");
        assertEquals(1, select("SELECT * FROM DTC_V").size());
    }
}
