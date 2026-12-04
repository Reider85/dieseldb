package diesel;

import diesel.view.ViewDependencyException;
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
class DropTableWithViewTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE DTV_SRC (ID LONG PRIMARY KEY)");
        execute("INSERT INTO DTV_SRC (ID) VALUES (1)");
        execute("CREATE VIEW DTV_V AS SELECT ID FROM DTV_SRC");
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
    void dropTableWithDependentViewIsRejectedWithoutCascade() {
        assertThrows(ViewDependencyException.class, () -> execute("DROP TABLE DTV_SRC"));
        assertEquals(1, select("SELECT * FROM DTV_SRC").size());
        assertEquals(1, select("SELECT * FROM DTV_V").size());
        assertEquals(1, select("SELECT * FROM DIESEL_VIEWS WHERE VIEW_NAME = 'DTV_V'").size());
    }

    @Test
    void dropTableWithTransitiveViewDependencyIsRejected() {
        execute("CREATE VIEW DTV_NESTED AS SELECT ID FROM DTV_V");
        assertThrows(ViewDependencyException.class, () -> execute("DROP TABLE DTV_SRC RESTRICT"));
        assertEquals(1, select("SELECT * FROM DTV_NESTED").size());
    }

    @Test
    void dropUnrelatedTableStillWorks() {
        execute("CREATE TABLE DTV_OTHER (ID LONG PRIMARY KEY)");
        execute("DROP TABLE DTV_OTHER");
        assertEquals(1, select("SELECT * FROM DTV_V").size());
    }
}
