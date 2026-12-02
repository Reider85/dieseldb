package diesel;

import diesel.constraint.CheckViolationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class CheckDdlTest {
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
    void alterAddCheckRejectsExistingViolatingRows() {
        database.executeQuery("CREATE TABLE D_BAD_ROWS (id LONG PRIMARY KEY, age LONG)", null);
        database.executeQuery("INSERT INTO D_BAD_ROWS (id, age) VALUES (1, -1)", null);
        assertThrows(CheckViolationException.class,
                () -> database.executeQuery("ALTER TABLE D_BAD_ROWS ADD CONSTRAINT ck_bad CHECK (age > 0)", null));
        assertTrue(database.getCatalog().getTableSchema("D_BAD_ROWS").getCheckConstraints().isEmpty());
    }

    @Test
    void inlineColumnCheckIsEnforced() {
        database.executeQuery("CREATE TABLE D_INLINE (id LONG PRIMARY KEY, "
                + "age LONG CHECK (age > 0))", null);
        database.executeQuery("INSERT INTO D_INLINE (id, age) VALUES (1, 10)", null);
        assertThrows(CheckViolationException.class,
                () -> database.executeQuery("INSERT INTO D_INLINE (id, age) VALUES (2, -10)", null));
    }

    @Test
    void checkOnUnknownColumnIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> database.executeQuery("CREATE TABLE D_UNKNOWN (id LONG PRIMARY KEY, "
                        + "CHECK (missing > 0))", null));
    }

    @Test
    void duplicateConstraintNameIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> database.executeQuery("CREATE TABLE D_DUP (id LONG PRIMARY KEY, "
                        + "CONSTRAINT ck_same CHECK (id > 0), CONSTRAINT ck_same CHECK (id < 100))", null));
    }

    @Test
    void subqueryInCheckIsRejected() {
        assertThrows(RuntimeException.class,
                () -> database.executeQuery("CREATE TABLE D_SUB (id LONG PRIMARY KEY, "
                        + "CHECK (id > (SELECT MAX(id) FROM D_SUB)))", null));
    }

    @Test
    void malformedCheckSyntaxIsRejected() {
        assertThrows(RuntimeException.class,
                () -> database.executeQuery("ALTER TABLE D_MISSING ADD CONSTRAINT ck_bad CHECK age > 0", null));
    }
}
