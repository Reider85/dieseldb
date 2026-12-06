package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt 4 #109: INET/CIDR literals, subnet operators and column storage. */
@Tag("query")
class InetTest {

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

    private void execute(String sql) {
        database.executeQuery(sql, null);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    private Object scalar(String expression) {
        return select(expression).get(0).values().iterator().next();
    }

    @Test
    void addressIsInsideSubnet() {
        assertEquals(Boolean.TRUE, scalar("SELECT '192.168.1.5' << '192.168.0.0/16'"));
        assertFalse((Boolean) scalar("SELECT '10.0.0.1' << '192.168.0.0/16'"));
        assertEquals(Boolean.TRUE, scalar("SELECT '192.168.0.0/16' >> '192.168.1.5'"));
        assertEquals(Boolean.FALSE, scalar("SELECT '192.168.1.5' >> '192.168.0.0/16'"));
    }

    @Test
    void overlappingNetworksAreDetected() {
        assertEquals(Boolean.TRUE, scalar("SELECT '192.168.0.0/16' && '192.168.1.0/24'"));
        assertEquals(Boolean.FALSE, scalar("SELECT '192.168.0.0/16' && '10.0.0.0/8'"));
    }

    @Test
    void inetAndCidrColumnsStoreCanonicalText() {
        execute("CREATE TABLE T_INET (ID LONG PRIMARY KEY, IP INET, NET CIDR)");
        execute("INSERT INTO T_INET (ID, IP, NET) VALUES (1, '192.168.1.5', '192.168.0.0/16')");
        Map<String, Object> row = select("SELECT IP, NET FROM T_INET WHERE ID = 1").get(0);
        assertEquals("192.168.1.5", row.get("IP"));
        assertEquals("192.168.0.0/16", row.get("NET"));
    }

    @Test
    void inetOperatorsWorkInWhereAndProjection() {
        execute("CREATE TABLE T_INET_FILTER (ID LONG PRIMARY KEY, IP INET)");
        execute("INSERT INTO T_INET_FILTER (ID, IP) VALUES (1, '192.168.1.5'), (2, '10.0.0.1')");
        List<Map<String, Object>> rows = select("SELECT ID FROM T_INET_FILTER WHERE IP << '192.168.0.0/16' ORDER BY ID");
        assertEquals(1, rows.size());
        assertEquals(1L, rows.get(0).get("ID"));
        assertEquals(0, select("SELECT ID FROM T_INET_FILTER WHERE IP << '172.16.0.0/12'").size());
        Map<String, Object> projected = select("SELECT IP << '192.168.0.0/16' AS matched FROM T_INET_FILTER WHERE ID = 1").get(0);
        assertEquals(Boolean.TRUE, projected.get("matched"));
        assertTrue(projected.containsKey("matched"));
        assertFalse(projected.keySet().stream().anyMatch(key -> key.startsWith("__JSONB_")));
    }

    @Test
    void inetColumnSurvivesRestart() {
        execute("CREATE TABLE T_INET_RESTART (ID LONG PRIMARY KEY, IP INET)");
        execute("INSERT INTO T_INET_RESTART (ID, IP) VALUES (1, '203.0.113.7')");
        database.close();
        database = new Database(tempDir.toString());
        assertEquals("203.0.113.7", select("SELECT IP FROM T_INET_RESTART WHERE ID = 1").get(0).get("IP"));
    }
}
