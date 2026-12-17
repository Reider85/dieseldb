package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import diesel.security.Authenticator;
import diesel.security.Session;
import diesel.security.UserStore;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt 4 #156: COPY TO exports in a format psql can read back. */
@Tag("query-full")
class CopyToTest {
    private Database database;

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE T (ID LONG PRIMARY KEY, NAME STRING, AGE INTEGER)", null);
        database.executeQuery("INSERT INTO T (ID, NAME, AGE) VALUES (1, 'Alice', 25)", null);
        database.executeQuery("INSERT INTO T (ID, NAME, AGE) VALUES (2, 'Bob\tJr', NULL)", null);
        database.executeQuery("INSERT INTO T (ID, NAME, AGE) VALUES (3, 'a,b\"c', 40)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void defaultOutputIsPsqlTextWithNullMarkerAndEscapes() throws IOException {
        Path file = tempDir.resolve("out.txt");
        assertEquals("COPY 3", database.executeQuery("COPY T TO '" + sqlPath(file) + "'", null));
        assertEquals("1\tAlice\t25\n2\tBob\\tJr\t\\N\n3\ta,b\"c\t40\n", Files.readString(file));
    }

    @Test
    void csvWithHeaderAndOptionsIsReadableByPsql() throws IOException {
        Path file = tempDir.resolve("out.csv");
        database.executeQuery("COPY T TO '" + sqlPath(file)
                + "' WITH (FORMAT csv, HEADER true, DELIMITER ';', NULL 'NULL', QUOTE '\"', ESCAPE '\\')", null);
        assertEquals("ID;NAME;AGE\n1;Alice;25\n2;Bob\tJr;NULL\n3;\\\"a,b\\\"c;40\n", Files.readString(file));
    }

    @Test
    void exportedFileRoundTripsThroughCopyFrom() throws IOException {
        Path file = tempDir.resolve("roundtrip.txt");
        database.executeQuery("COPY T TO '" + sqlPath(file) + "'", null);
        database.executeQuery("CREATE TABLE T2 (ID LONG PRIMARY KEY, NAME STRING, AGE INTEGER)", null);
        assertEquals("COPY 3", database.executeQuery("COPY T2 FROM '" + sqlPath(file) + "'", null));
        assertEquals(3L, count("T2"));
        List<?> rows = (List<?>) database.executeQuery("SELECT NAME FROM T2 WHERE ID = 2", null);
        assertEquals("Bob\tJr", value(rows.get(0), "NAME"));
    }

    @Test
    void uncommittedRowsAreNotExported() throws IOException {
        String started = (String) database.executeQuery("BEGIN", null);
        UUID tx = UUID.fromString(started.substring("Transaction started: ".length()));
        database.executeQuery("INSERT INTO T (ID, NAME, AGE) VALUES (4, 'Hidden', 1)", tx);
        Path file = tempDir.resolve("visible.txt");
        assertEquals("COPY 3", database.executeQuery("COPY T TO '" + sqlPath(file) + "'", null));
        assertFalse(Files.readString(file).contains("Hidden"));
        database.executeQuery("ROLLBACK", tx);
        assertEquals(3L, count("T"));
    }

    @Test
    void embeddedStdoutIsRejectedWithClearMessage() {
        RuntimeException error = assertThrows(RuntimeException.class,
                () -> database.executeQuery("COPY T TO STDOUT", null));
        assertTrue(error.getMessage().contains("libpq client"));
    }

    @Test
    void copyToRequiresSelectPrivilege() throws IOException {
        UserStore userStore = database.getUserStore();
        userStore.createUser("bob", "password");
        userStore.createRole("copy_reader");
        userStore.grantRoleToUser("bob", "copy_reader");
        userStore.resetAdminPassword();
        Authenticator authenticator = new Authenticator(userStore);
        Session bootstrap = authenticator.authenticate("admin", UserStore.DEFAULT_ADMIN_PASSWORD);
        database.executeQuery("ALTER USER admin PASSWORD 'adminpass'", null, bootstrap);
        Session admin = authenticator.authenticate("admin", "adminpass");
        Session bob = authenticator.authenticate("bob", "password");

        Path file = tempDir.resolve("denied.txt");
        assertThrows(RuntimeException.class, () -> database.executeQuery(
                "COPY T TO '" + sqlPath(file) + "'", null, bob));
        database.executeQuery("GRANT SELECT ON T TO copy_reader", null, admin);
        assertEquals("COPY 3", database.executeQuery(
                "COPY T TO '" + sqlPath(file) + "'", null, bob));
    }

    private long count(String table) {
        List<?> rows = (List<?>) database.executeQuery("SELECT COUNT(*) AS N FROM " + table, null);
        return ((Number) value(rows.get(0), "N")).longValue();
    }

    private static Object value(Object row, String column) {
        return ((Map<?, ?>) row).get(column);
    }

    private static String sqlPath(Path path) {
        return path.toAbsolutePath().toString().replace('\\', '/');
    }
}
