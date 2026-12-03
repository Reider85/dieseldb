package diesel;

import diesel.constraint.CheckViolationException;
import diesel.constraint.ForeignKeyViolationException;
import diesel.constraint.NotNullViolationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class DropConstraintTest {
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
    void dropNamedCheckStopsValidation() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE DC_CHECK (id LONG PRIMARY KEY, age LONG, "
                + "CONSTRAINT ck_dc_age CHECK (age > 0))", null);
        assertThrows(CheckViolationException.class,
                () -> database.executeQuery("INSERT INTO DC_CHECK (id, age) VALUES (1, -1)", null));
        database.executeQuery("ALTER TABLE DC_CHECK DROP CONSTRAINT ck_dc_age", null);
        database.executeQuery("INSERT INTO DC_CHECK (id, age) VALUES (2, -1)", null);
        assertEquals(1, select("SELECT id FROM DC_CHECK").size());
        assertTrue(database.getCatalog().getTableSchema("DC_CHECK").getCheckConstraints().isEmpty());
    }

    @Test
    void dropNamedForeignKeyStopsValidation() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE DC_PARENT (id LONG PRIMARY KEY)", null);
        database.executeQuery("CREATE TABLE DC_CHILD (id LONG PRIMARY KEY, parent_id LONG, "
                + "CONSTRAINT fk_dc_child FOREIGN KEY (parent_id) REFERENCES DC_PARENT(id))", null);
        assertThrows(ForeignKeyViolationException.class,
                () -> database.executeQuery("INSERT INTO DC_CHILD (id, parent_id) VALUES (1, 99)", null));
        database.executeQuery("ALTER TABLE DC_CHILD DROP CONSTRAINT fk_dc_child", null);
        database.executeQuery("INSERT INTO DC_CHILD (id, parent_id) VALUES (2, 99)", null);
        assertEquals(1, select("SELECT id FROM DC_CHILD").size());
        assertTrue(database.getCatalog().getTableSchema("DC_CHILD").getForeignKeys().isEmpty());
    }

    @Test
    void dropNamedNotNullStopsValidation() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE DC_NN (id LONG PRIMARY KEY, "
                + "name STRING CONSTRAINT nn_dc_name NOT NULL)", null);
        assertThrows(NotNullViolationException.class,
                () -> database.executeQuery("INSERT INTO DC_NN (id, name) VALUES (1, NULL)", null));
        database.executeQuery("ALTER TABLE DC_NN DROP CONSTRAINT nn_dc_name", null);
        database.executeQuery("INSERT INTO DC_NN (id, name) VALUES (2, NULL)", null);
        assertTrue(column("DC_NN", "name").isNullable());
    }

    @Test
    void dropNamedDefaultStopsApplying() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE DC_DF (id LONG PRIMARY KEY, "
                + "score LONG CONSTRAINT df_dc_score DEFAULT 7)", null);
        database.executeQuery("INSERT INTO DC_DF (id) VALUES (1)", null);
        assertEquals(7L, ((Number) select("SELECT score FROM DC_DF").get(0).get("score")).longValue());
        database.executeQuery("ALTER TABLE DC_DF DROP CONSTRAINT df_dc_score", null);
        database.executeQuery("INSERT INTO DC_DF (id, score) VALUES (2, NULL)", null);
        assertTrue(select("SELECT score FROM DC_DF").stream()
                .anyMatch(row -> row.get("score") == null));
        assertNull(column("DC_DF", "score").getDefaultExpression());
    }

    @Test
    void restrictIsAcceptedAndGarbageIsRejected() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE DC_RESTRICT (id LONG PRIMARY KEY, "
                + "CONSTRAINT ck_dc_restrict CHECK (id > 0))", null);
        database.executeQuery("ALTER TABLE DC_RESTRICT DROP CONSTRAINT ck_dc_restrict RESTRICT", null);
        assertTrue(database.getCatalog().getTableSchema("DC_RESTRICT").getCheckConstraints().isEmpty());
        assertThrows(SyntaxErrorException.class,
                () -> database.executeQuery(
                        "ALTER TABLE DC_RESTRICT DROP CONSTRAINT ck_dc_restrict GARBAGE", null));
    }

    private diesel.storage.page.CatalogSchema.ColumnSchema column(String table, String column) {
        for (diesel.storage.page.CatalogSchema.ColumnSchema schema
                : database.getCatalog().getTableSchema(table).getColumns()) {
            if (schema.getName().equalsIgnoreCase(column)) {
                return schema;
            }
        }
        throw new AssertionError("Column not found in catalog: " + table + "." + column);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
