package diesel;

import diesel.constraint.ConstraintDependencyException;
import diesel.constraint.ForeignKeyViolationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class DropWithDependencyTest {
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
    void dropWithoutCascadeFailsWhenForeignKeyDependsOnUniqueKey() {
        setup();
        ConstraintDependencyException error = assertThrows(ConstraintDependencyException.class,
                () -> database.executeQuery("ALTER TABLE DEP_P DROP CONSTRAINT uq_dep_code", null));
        assertTrue(error.getMessage().contains("FK_DEP_CHILD"), error.getMessage());
        assertTrue(database.getTable("DEP_P").getNamedUniqueConstraints().containsKey("UQ_DEP_CODE"));
        assertTrue(database.getTable("DEP_C").getForeignKeys().size() == 1);
    }

    @Test
    void explicitRestrictAlsoFails() {
        setup();
        assertThrows(ConstraintDependencyException.class,
                () -> database.executeQuery(
                        "ALTER TABLE DEP_P DROP CONSTRAINT uq_dep_code RESTRICT", null));
    }

    @Test
    void droppingDependentForeignKeyItselfIsAllowed() {
        setup();
        assertThrows(ForeignKeyViolationException.class,
                () -> database.executeQuery("INSERT INTO DEP_C (id, parent_code) VALUES (1, 99)", null));
        database.executeQuery("ALTER TABLE DEP_C DROP CONSTRAINT fk_dep_child", null);
        assertTrue(database.getTable("DEP_C").getForeignKeys().isEmpty());
        database.executeQuery("INSERT INTO DEP_C (id, parent_code) VALUES (2, 99)", null);
    }

    private void setup() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE DEP_P (id LONG PRIMARY KEY, code LONG)", null);
        database.executeQuery("CREATE UNIQUE INDEX uq_dep_code ON DEP_P (code)", null);
        database.executeQuery("CREATE TABLE DEP_C (id LONG PRIMARY KEY, parent_code LONG, "
                + "CONSTRAINT fk_dep_child FOREIGN KEY (parent_code) REFERENCES DEP_P(code))", null);
    }
}
