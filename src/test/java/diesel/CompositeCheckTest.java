package diesel;

import diesel.constraint.CheckViolationException;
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
class CompositeCheckTest {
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
    void allPartsOfCompositeConditionAreEnforced() {
        database.executeQuery("CREATE TABLE COMP_AND (id LONG PRIMARY KEY, age LONG, email STRING, "
                + "CHECK (age > 0 AND age < 150 AND email LIKE '%@%'))", null);
        insert(1, 25, "user@example.com");
        assertThrows(CheckViolationException.class, () -> insert(2, 0, "user@example.com"));
        assertThrows(CheckViolationException.class, () -> insert(3, 200, "user@example.com"));
        assertThrows(CheckViolationException.class, () -> insert(4, 25, "no-at-sign"));
        assertEquals(1, select("SELECT id FROM COMP_AND").size());
    }

    @Test
    void parenthesizedOrConditionIsEnforced() {
        database.executeQuery("CREATE TABLE COMP_OR (id LONG PRIMARY KEY, age LONG, email STRING, "
                + "CHECK ((age < 10 OR age > 100) AND email LIKE '%@%'))", null);
        insert("COMP_OR", 1, 5, "a@b.com");
        insert("COMP_OR", 2, 200, "a@b.com");
        assertThrows(CheckViolationException.class, () -> insert("COMP_OR", 3, 50, "a@b.com"));
        assertThrows(CheckViolationException.class, () -> insert("COMP_OR", 4, 5, "no-at"));
    }

    @Test
    void nullValueDoesNotViolateCheck() {
        database.executeQuery("CREATE TABLE COMP_NULL (id LONG PRIMARY KEY, age LONG, "
                + "CHECK (age > 0))", null);
        database.executeQuery("INSERT INTO COMP_NULL (id, age) VALUES (1, NULL)", null);
        assertEquals(1, select("SELECT id FROM COMP_NULL").size());
    }

    @Test
    void updateViolationLeavesOriginalRowUnchanged() {
        database.executeQuery("CREATE TABLE COMP_UPD (id LONG PRIMARY KEY, age LONG, "
                + "CHECK (age > 0 AND age < 150))", null);
        database.executeQuery("INSERT INTO COMP_UPD (id, age) VALUES (1, 30)", null);
        assertThrows(CheckViolationException.class,
                () -> database.executeQuery("UPDATE COMP_UPD SET age = -1 WHERE id = 1", null));
        assertEquals(30L, ((Number) select("SELECT age FROM COMP_UPD").get(0).get("age")).longValue());
    }

    @Test
    void multiRowInsertWithViolationIsRejected() {
        database.executeQuery("CREATE TABLE COMP_MULTI (id LONG PRIMARY KEY, age LONG, "
                + "CHECK (age > 0))", null);
        assertThrows(CheckViolationException.class,
                () -> database.executeQuery("INSERT INTO COMP_MULTI (id, age) VALUES (1, 5), (2, -5)", null));
    }

    private void insert(int id, int age, String email) {
        insert("COMP_AND", id, age, email);
    }

    private void insert(String table, int id, int age, String email) {
        database.executeQuery("INSERT INTO " + table + " (id, age, email) VALUES ("
                + id + ", " + age + ", '" + email + "')", null);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
