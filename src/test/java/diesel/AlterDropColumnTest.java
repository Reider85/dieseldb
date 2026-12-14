package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * BASE SQL acceptance for prompt4 #149: {@code ALTER TABLE ... DROP COLUMN}
 * removes the column from SELECT * and from explicit projection.
 */
@Tag("query")
class AlterDropColumnTest {
    @TempDir
    Path tempDir;

    private Database database;

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void dropColumnRemovesItFromSelectStarAndProjection() {
        setup();
        database.executeQuery("ALTER TABLE ADC_T DROP COLUMN NAME", null);

        Table table = database.getTable("ADC_T");
        assertFalse(table.getColumns().contains("NAME"));
        assertFalse(table.getColumnTypes().containsKey("NAME"));

        List<Map<String, Object>> star = select("SELECT * FROM ADC_T");
        assertEquals(2, star.size());
        assertTrue(star.stream().noneMatch(row -> row.containsKey("NAME")));
        assertTrue(star.stream().allMatch(row -> row.containsKey("ID") && row.containsKey("AGE")));

        List<Map<String, Object>> explicit = select("SELECT NAME FROM ADC_T WHERE ID = 1");
        assertEquals(1, explicit.size());
        assertFalse(explicit.get(0).containsKey("NAME"));
    }

    @Test
    void dropColumnWithCopyAlgorithmRemovesItToo() {
        setup();
        database.executeQuery("ALTER TABLE ADC_T DROP COLUMN NAME ALGORITHM=COPY", null);
        await().atMost(10, TimeUnit.SECONDS)
                .until(() -> !database.getTable("ADC_T").getColumns().contains("NAME"));

        List<Map<String, Object>> star = select("SELECT * FROM ADC_T");
        assertEquals(2, star.size());
        assertTrue(star.stream().noneMatch(row -> row.containsKey("NAME")));
    }

    private void setup() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE ADC_T (ID LONG PRIMARY KEY, NAME STRING, AGE LONG)", null);
        database.executeQuery("INSERT INTO ADC_T (ID, NAME, AGE) VALUES (1, 'alice', 30)", null);
        database.executeQuery("INSERT INTO ADC_T (ID, NAME, AGE) VALUES (2, 'bob', 40)", null);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
