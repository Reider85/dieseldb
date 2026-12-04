package diesel;

import diesel.view.NonUpdatableViewException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class NonUpdatableViewTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE UV_NU_SRC (ID LONG PRIMARY KEY, NAME STRING)");
        execute("INSERT INTO UV_NU_SRC (ID, NAME) VALUES (1, 'a'), (2, 'b')");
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

    @Test
    void aggregateViewRejectsInsertAndUpdate() {
        execute("CREATE VIEW UV_NU_AGG AS SELECT COUNT(*) AS CNT FROM UV_NU_SRC");
        NonUpdatableViewException insertError = assertThrows(NonUpdatableViewException.class,
                () -> execute("INSERT INTO UV_NU_AGG (CNT) VALUES (1)"));
        assertTrue(insertError.getMessage().contains("not updatable"), insertError.getMessage());
        assertThrows(NonUpdatableViewException.class,
                () -> execute("UPDATE UV_NU_AGG SET CNT = 2"));
    }

    @Test
    void distinctViewRejectsDml() {
        execute("CREATE VIEW UV_NU_DISTINCT AS SELECT DISTINCT NAME FROM UV_NU_SRC");
        assertThrows(NonUpdatableViewException.class,
                () -> execute("INSERT INTO UV_NU_DISTINCT (NAME) VALUES ('c')"));
        assertThrows(NonUpdatableViewException.class,
                () -> execute("DELETE FROM UV_NU_DISTINCT WHERE NAME = 'a'"));
    }

    @Test
    void joinViewRejectsDml() {
        execute("CREATE TABLE UV_NU_OTHER (ID LONG PRIMARY KEY, LABEL STRING)");
        execute("CREATE VIEW UV_NU_JOIN AS SELECT a.ID, b.LABEL FROM UV_NU_SRC a "
                + "JOIN UV_NU_OTHER b ON a.ID = b.ID");
        assertThrows(NonUpdatableViewException.class,
                () -> execute("UPDATE UV_NU_JOIN SET LABEL = 'z' WHERE ID = 1"));
    }

    @Test
    void dmlOnRegularTableIsUnaffected() {
        execute("UPDATE UV_NU_SRC SET NAME = 'updated' WHERE ID = 1");
        execute("DELETE FROM UV_NU_SRC WHERE ID = 2");
        assertThrows(diesel.TableNotFoundException.class,
                () -> execute("UPDATE UV_NU_MISSING SET NAME = 'x'"));
    }
}
