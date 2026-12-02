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
class CheckConstraintTest {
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

    private void create(String name, String checkClause) {
        database.executeQuery("CREATE TABLE " + name
                + " (id LONG PRIMARY KEY, age LONG, email STRING, " + checkClause + ")", null);
    }

    private void insert(String table, long age, String email) {
        database.executeQuery("INSERT INTO " + table + " (id, age, email) VALUES (1, "
                + age + ", '" + email + "')", null);
    }

    private void assertViolation(String table, long age, String email) {
        assertThrows(CheckViolationException.class, () -> insert(table, age, email));
    }

    @Test
    void greaterThanConditionIsEnforced() {
        create("C_GT", "CHECK (age > 0)");
        insert("C_GT", 1, "a@b.com");
        assertViolation("C_GT", 0, "a@b.com");
        assertEquals(1, select("SELECT id FROM C_GT").size());
    }

    @Test
    void greaterOrEqualConditionIsEnforced() {
        create("C_GE", "CHECK (age >= 0)");
        insert("C_GE", 0, "a@b.com");
        assertViolation("C_GE", -1, "a@b.com");
    }

    @Test
    void lessThanConditionIsEnforced() {
        create("C_LT", "CHECK (age < 150)");
        insert("C_LT", 149, "a@b.com");
        assertViolation("C_LT", 150, "a@b.com");
    }

    @Test
    void lessOrEqualConditionIsEnforced() {
        create("C_LE", "CHECK (age <= 150)");
        insert("C_LE", 150, "a@b.com");
        assertViolation("C_LE", 151, "a@b.com");
    }

    @Test
    void equalityConditionIsEnforced() {
        create("C_EQ", "CHECK (age = 1)");
        insert("C_EQ", 1, "a@b.com");
        assertViolation("C_EQ", 2, "a@b.com");
    }

    @Test
    void notEqualsConditionIsEnforced() {
        create("C_NE", "CHECK (age <> 0)");
        insert("C_NE", 1, "a@b.com");
        assertViolation("C_NE", 0, "a@b.com");
    }

    @Test
    void inConditionIsEnforced() {
        create("C_IN", "CHECK (age IN (1, 2, 3))");
        insert("C_IN", 2, "a@b.com");
        assertViolation("C_IN", 4, "a@b.com");
    }

    @Test
    void likeConditionIsEnforced() {
        create("C_LIKE", "CHECK (email LIKE '%@%')");
        insert("C_LIKE", 1, "a@b.com");
        assertViolation("C_LIKE", 1, "no-at-sign");
    }

    @Test
    void notLikeConditionIsEnforced() {
        create("C_NLIKE", "CHECK (email NOT LIKE '%spam%')");
        insert("C_NLIKE", 1, "a@b.com");
        assertViolation("C_NLIKE", 1, "spam@example.com");
    }

    @Test
    void isNotNullConditionIsEnforced() {
        create("C_NN", "CHECK (email IS NOT NULL)");
        insert("C_NN", 1, "a@b.com");
        assertThrows(CheckViolationException.class,
                () -> database.executeQuery("INSERT INTO C_NN (id, age, email) VALUES (2, 1, NULL)", null));
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
