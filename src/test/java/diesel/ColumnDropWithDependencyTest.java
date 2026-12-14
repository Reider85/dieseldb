package diesel;

import diesel.constraint.ConstraintDependencyException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * DEPENDENCY acceptance for prompt4 #149: a CHECK constraint, a foreign key or
 * a view that references the column blocks DROP COLUMN unless CASCADE is given.
 */
@Tag("query")
class ColumnDropWithDependencyTest {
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
    void checkConstraintBlocksDropWithoutCascade() {
        setupCheck();
        ConstraintDependencyException error = assertThrows(ConstraintDependencyException.class,
                () -> database.executeQuery("ALTER TABLE CDW_T DROP COLUMN AGE", null));
        assertTrue(error.getMessage().contains("CK_CDW_AGE"), error.getMessage());
        assertTrue(error.getMessage().contains("use CASCADE"), error.getMessage());
        assertTrue(database.getTable("CDW_T").getColumns().contains("AGE"));
        assertEquals(1, database.getTable("CDW_T").getCheckConstraints().size());
    }

    @Test
    void explicitRestrictAlsoBlocksDrop() {
        setupCheck();
        assertThrows(ConstraintDependencyException.class,
                () -> database.executeQuery("ALTER TABLE CDW_T DROP COLUMN AGE RESTRICT", null));
        assertTrue(database.getTable("CDW_T").getColumns().contains("AGE"));
    }

    @Test
    void unrelatedColumnCanStillBeDropped() {
        setupCheck();
        database.executeQuery("ALTER TABLE CDW_T DROP COLUMN NOTE", null);
        assertFalse(database.getTable("CDW_T").getColumns().contains("NOTE"));
        assertTrue(database.getTable("CDW_T").getColumns().contains("AGE"));
        assertEquals(1, database.getTable("CDW_T").getCheckConstraints().size());
    }

    @Test
    void foreignKeyOnColumnBlocksDrop() {
        setupForeignKey();
        ConstraintDependencyException error = assertThrows(ConstraintDependencyException.class,
                () -> database.executeQuery("ALTER TABLE CDW_C DROP COLUMN PARENT_CODE", null));
        assertTrue(error.getMessage().contains("FK_CDW"), error.getMessage());
        assertTrue(database.getTable("CDW_C").getColumns().contains("PARENT_CODE"));
        assertEquals(1, database.getTable("CDW_C").getForeignKeys().size());
    }

    @Test
    void foreignKeyReferencingColumnBlocksParentDrop() {
        setupForeignKey();
        assertThrows(ConstraintDependencyException.class,
                () -> database.executeQuery("ALTER TABLE CDW_P DROP COLUMN CODE", null));
        assertTrue(database.getTable("CDW_P").getColumns().contains("CODE"));
        assertEquals(1, database.getTable("CDW_C").getForeignKeys().size());
    }

    @Test
    void viewReferencingColumnBlocksDrop() {
        setupView();
        ConstraintDependencyException error = assertThrows(ConstraintDependencyException.class,
                () -> database.executeQuery("ALTER TABLE CDW_SRC DROP COLUMN AGE", null));
        assertTrue(error.getMessage().contains("CDW_V"), error.getMessage());
        assertTrue(database.getTable("CDW_SRC").getColumns().contains("AGE"));
        assertEquals(1, select("SELECT * FROM CDW_V").size());
    }

    private void setupCheck() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CDW_T (ID LONG PRIMARY KEY, AGE LONG, NOTE STRING,"
                + " CONSTRAINT ck_cdw_age CHECK (AGE > 0))", null);
    }

    private void setupForeignKey() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CDW_P (ID LONG PRIMARY KEY, CODE LONG)", null);
        database.executeQuery("CREATE UNIQUE INDEX uq_cdw_code ON CDW_P (CODE)", null);
        database.executeQuery("CREATE TABLE CDW_C (ID LONG PRIMARY KEY, PARENT_CODE LONG,"
                + " CONSTRAINT fk_cdw_child FOREIGN KEY (PARENT_CODE) REFERENCES CDW_P(CODE))", null);
    }

    private void setupView() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE CDW_SRC (ID LONG PRIMARY KEY, AGE LONG)", null);
        database.executeQuery("INSERT INTO CDW_SRC (ID, AGE) VALUES (1, 30)", null);
        database.executeQuery("CREATE VIEW CDW_V AS SELECT ID, AGE FROM CDW_SRC", null);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }
}
