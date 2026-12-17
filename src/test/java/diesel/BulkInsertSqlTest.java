package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt 4 #155: SQL-level BULK INSERT correctness and statement atomicity. */
@Tag("query-full")
class BulkInsertSqlTest {
    private Database database;

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE BULK (ID LONG PRIMARY KEY, NAME STRING, AGE INTEGER)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void bulkInsertLoadsRowsAndReportsCount() throws IOException {
        Path csv = write("data.csv", """
                ID,NAME,AGE
                1,Alice,25
                2,Bob,30
                3,Carol,35
                """);
        Object result = database.executeQuery("BULK INSERT INTO BULK FROM '" + sqlPath(csv) + "'", null);
        assertTrue(result.toString().contains("Bulk inserted 3 rows into BULK"));
        assertEquals(3L, count(null));
        List<?> rows = rows("SELECT ID, NAME, AGE FROM BULK ORDER BY ID", null);
        assertEquals("Alice", value(rows.get(0), "NAME"));
        assertEquals(35, value(rows.get(2), "AGE"));
    }

    @Test
    void bulkInsertAcceptsOptionalIntoAndQuotedCsvCells() throws IOException {
        Path csv = write("quoted.csv", """
                ID,NAME,AGE
                1,"Doe, Jane",25
                2,"",30
                3,,35
                """);
        database.executeQuery("BULK INSERT BULK FROM '" + sqlPath(csv) + "'", null);
        List<?> rows = rows("SELECT ID, NAME FROM BULK ORDER BY ID", null);
        assertEquals("Doe, Jane", value(rows.get(0), "NAME"));
        assertEquals("", value(rows.get(1), "NAME"));
        assertNull(value(rows.get(2), "NAME"));
    }

    @Test
    void failedBulkInsertLeavesNoPartialRows() throws IOException {
        Path csv = write("duplicate.csv", """
                ID,NAME,AGE
                1,A,25
                2,B,30
                2,C,35
                """);
        assertThrows(RuntimeException.class,
                () -> database.executeQuery("BULK INSERT INTO BULK FROM '" + sqlPath(csv) + "'", null));
        assertEquals(0L, count(null));
    }

    @Test
    void unknownColumnLeavesNoPartialRows() throws IOException {
        Path csv = write("unknown.csv", """
                ID,EXTRA,AGE
                1,X,25
                """);
        assertThrows(RuntimeException.class,
                () -> database.executeQuery("BULK INSERT INTO BULK FROM '" + sqlPath(csv) + "'", null));
        assertEquals(0L, count(null));
    }

    @Test
    void rejectsMissingFileAndUnsupportedFormat() {
        assertThrows(RuntimeException.class,
                () -> database.executeQuery("BULK INSERT INTO BULK FROM '" + sqlPath(tempDir.resolve("missing.csv")) + "'", null));
        assertThrows(RuntimeException.class,
                () -> database.executeQuery("BULK INSERT INTO BULK FROM '" + sqlPath(tempDir.resolve("data.txt")) + "'", null));
    }

    @Test
    void bulkInsertParticipatesInExplicitTransaction() throws IOException {
        Path first = write("tx1.csv", "ID,NAME,AGE\n1,A,25\n2,B,30\n");
        UUID tx = begin();
        database.executeQuery("BULK INSERT INTO BULK FROM '" + sqlPath(first) + "'", tx);
        assertEquals(2L, count(tx));
        database.executeQuery("ROLLBACK", tx);
        assertEquals(0L, count(null));
    }

    @Test
    void statementRollbackToInternalMarkerKeepsEarlierTransactionWork() throws IOException {
        Path first = write("sp1.csv", "ID,NAME,AGE\n1,A,25\n2,B,30\n");
        Path second = write("sp2.csv", "ID,NAME,AGE\n3,C,35\n4,D,40\n");
        UUID tx = begin();
        database.executeQuery("BULK INSERT INTO BULK FROM '" + sqlPath(first) + "'", tx);
        database.executeQuery("BULK INSERT INTO BULK FROM '" + sqlPath(second) + "'", tx);
        assertEquals(4L, count(tx));
        assertThrows(RuntimeException.class, () -> database.executeQuery(
                "BULK INSERT INTO BULK FROM '" + sqlPath(write("bad.csv", "ID,NAME,AGE\n5,X,25\n5,Y,30\n")) + "'", tx));
        assertEquals(4L, count(tx));
        database.executeQuery("COMMIT", tx);
        assertEquals(4L, count(null));
    }

    private UUID begin() {
        String result = (String) database.executeQuery("BEGIN", null);
        return UUID.fromString(result.substring("Transaction started: ".length()));
    }

    private long count(UUID tx) {
        List<?> rows = rows("SELECT COUNT(*) AS N FROM BULK", tx);
        return ((Number) value(rows.get(0), "N")).longValue();
    }

    @SuppressWarnings("unchecked")
    private List<?> rows(String sql, UUID tx) {
        return (List<?>) database.executeQuery(sql, tx);
    }

    private static Object value(Object row, String column) {
        return ((Map<?, ?>) row).get(column);
    }

    private Path write(String name, String content) throws IOException {
        Path path = tempDir.resolve(name);
        Files.writeString(path, content);
        return path;
    }

    private static String sqlPath(Path path) {
        return path.toAbsolutePath().toString().replace('\\', '/');
    }
}
