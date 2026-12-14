package diesel;

import diesel.view.ViewNotFoundException;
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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CASCADE acceptance for prompt4 #149: DROP COLUMN CASCADE removes dependent
 * CHECK/FK constraints and views together with the column.
 */
@Tag("query")
class ColumnDropCascadeTest {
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
    void cascadeDropsCheckConstraintWithColumn() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CDC_T (ID LONG PRIMARY KEY, AGE LONG,"
                + " CONSTRAINT ck_cdc_age CHECK (AGE > 0))", null);

        database.executeQuery("ALTER TABLE CDC_T DROP COLUMN AGE CASCADE", null);

        Table table = database.getTable("CDC_T");
        assertFalse(table.getColumns().contains("AGE"));
        assertTrue(table.getCheckConstraints().isEmpty());
        assertTrue(database.getCatalog().getTableSchema("CDC_T").getCheckConstraints().isEmpty());
        List<Map<String, Object>> rows = select("SELECT * FROM CDC_T");
        assertTrue(rows.isEmpty());
        database.executeQuery("INSERT INTO CDC_T (ID) VALUES (1)", null);
        assertEquals(1, select("SELECT * FROM CDC_T").size());
    }

    @Test
    void cascadeDropsForeignKeyReferencingColumn() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CDC_P (ID LONG PRIMARY KEY, CODE LONG)", null);
        database.executeQuery("CREATE UNIQUE INDEX uq_cdc_code ON CDC_P (CODE)", null);
        database.executeQuery("CREATE TABLE CDC_C (ID LONG PRIMARY KEY, PARENT_CODE LONG,"
                + " CONSTRAINT fk_cdc_child FOREIGN KEY (PARENT_CODE) REFERENCES CDC_P(CODE))", null);

        database.executeQuery("ALTER TABLE CDC_P DROP COLUMN CODE CASCADE", null);
        await().atMost(10, TimeUnit.SECONDS)
                .until(() -> !database.getTable("CDC_P").getColumns().contains("CODE"));

        assertFalse(database.getTable("CDC_P").getColumns().contains("CODE"));
        assertTrue(database.getTable("CDC_C").getForeignKeys().isEmpty());
        assertTrue(database.getCatalog().getTableSchema("CDC_C").getForeignKeys().isEmpty());
        database.executeQuery("INSERT INTO CDC_C (ID, PARENT_CODE) VALUES (1, 999)", null);
        assertEquals(1, select("SELECT ID FROM CDC_C").size());
    }

    @Test
    void cascadeDropsDependentView() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CDC_SRC (ID LONG PRIMARY KEY, AGE LONG)", null);
        database.executeQuery("INSERT INTO CDC_SRC (ID, AGE) VALUES (1, 30)", null);
        database.executeQuery("CREATE VIEW CDC_V AS SELECT ID, AGE FROM CDC_SRC", null);

        database.executeQuery("ALTER TABLE CDC_SRC DROP COLUMN AGE CASCADE", null);

        assertFalse(database.getTable("CDC_SRC").getColumns().contains("AGE"));
        assertThrows(ViewNotFoundException.class,
                () -> database.executeQuery("DROP VIEW CDC_V", null));
        List<Map<String, Object>> rows = select("SELECT * FROM CDC_SRC");
        assertEquals(1, rows.size());
        assertTrue(rows.stream().noneMatch(row -> row.containsKey("AGE")));
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
