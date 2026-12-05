package diesel;

import diesel.types.UuidType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class UuidTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        execute("CREATE TABLE UUID_T (ID LONG PRIMARY KEY, CODE UUID, NAME STRING)");
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    private void execute(String sql) {
        database.executeQuery(sql, null);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    @Test
    void genRandomUuidReturnsVersionFourUuid() {
        List<Map<String, Object>> rows = select("SELECT gen_random_uuid() AS generated");
        assertEquals(1, rows.size());
        UUID value = UUID.fromString(String.valueOf(rows.get(0).get("generated")));
        assertTrue(UuidType.isV4(value), "expected an RFC 4122 v4 UUID, got " + value);
    }

    @Test
    void functionWorksInInsertValuesAndDefault() {
        execute("INSERT INTO UUID_T (ID, CODE, NAME) VALUES (1, gen_random_uuid(), 'a')");
        execute("CREATE TABLE UUID_DEFAULT (CODE UUID PRIMARY KEY DEFAULT gen_random_uuid(), NAME STRING)");
        execute("INSERT INTO UUID_DEFAULT (NAME) VALUES ('a')");
        List<Map<String, Object>> rows = select("SELECT CODE FROM UUID_T WHERE ID = 1");
        assertEquals(1, rows.size());
        assertTrue(UuidType.isV4(UUID.fromString(String.valueOf(rows.get(0).get("CODE")))));
        List<Map<String, Object>> defaults = select("SELECT CODE FROM UUID_DEFAULT");
        assertEquals(1, defaults.size());
        assertTrue(UuidType.isV4(UUID.fromString(String.valueOf(defaults.get(0).get("CODE")))));
    }

    @Test
    void primaryKeyUuidIsUnique() {
        execute("CREATE TABLE UUID_PK (CODE UUID PRIMARY KEY, NAME STRING)");
        String id = UUID.randomUUID().toString();
        execute("INSERT INTO UUID_PK (CODE, NAME) VALUES ('" + id + "', 'a')");
        assertThrows(Exception.class, () -> execute(
                "INSERT INTO UUID_PK (CODE, NAME) VALUES ('" + id + "', 'b')"));
        assertEquals(1, select("SELECT CODE FROM UUID_PK").size());
    }

    @Test
    void uniqueIndexOnUuidIsEnforced() {
        execute("CREATE UNIQUE INDEX uq_uuid_code ON UUID_T (CODE)");
        String id = UUID.randomUUID().toString();
        execute("INSERT INTO UUID_T (ID, CODE, NAME) VALUES (1, '" + id + "', 'a')");
        assertThrows(Exception.class, () -> execute(
                "INSERT INTO UUID_T (ID, CODE, NAME) VALUES (2, '" + id + "', 'b')"));
        List<Map<String, Object>> rows = select("SELECT ID FROM UUID_T WHERE CODE = '" + id + "'");
        assertEquals(1, rows.size());
    }

    @Test
    void generatedValuesAreDistinct() {
        Object first = select("SELECT gen_random_uuid() AS u").get(0).get("u");
        Object second = select("SELECT gen_random_uuid() AS u").get(0).get("u");
        assertNotEquals(first, second);
    }
}
