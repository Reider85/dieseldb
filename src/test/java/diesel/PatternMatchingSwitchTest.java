package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Tag("query")
class PatternMatchingSwitchTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE QT (ID LONG PRIMARY KEY, NAME STRING)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    private String classify(String sql) {
        return QueryOptimizer.queryTypeOf(new QueryParser().parse(sql, database));
    }

    @Test
    void classifiesCoreStatementTypes() {
        assertEquals("SELECT", classify("SELECT ID FROM QT"));
        assertEquals("INSERT", classify("INSERT INTO QT (ID, NAME) VALUES (1, 'a')"));
        assertEquals("UPDATE", classify("UPDATE QT SET NAME = 'b' WHERE ID = 1"));
        assertEquals("DELETE", classify("DELETE FROM QT WHERE ID = 1"));
        assertEquals("DDL", classify("CREATE TABLE QT2 (ID LONG)"));
        assertEquals("DDL", classify("DROP TABLE QT2"));
    }

    @Test
    void classifiesCopyDirectionAndCte() {
        assertEquals("INSERT", classify("COPY QT FROM 'in.csv'"));
        assertEquals("SELECT", classify("COPY QT TO 'out.csv'"));
        assertEquals("SELECT", classify("WITH c AS (SELECT ID FROM QT) SELECT ID FROM c"));
    }

    @Test
    void classifiesTransactionalQueryAsOther() {
        assertEquals("OTHER", QueryOptimizer.queryTypeOf(new BeginTransactionQuery(null)));
    }
}
