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

/** Prompt 4 #109: IPv6 INET/CIDR literals and containment operators. */
@Tag("query")
class InetIpv6Test {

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
    void compressedIpv6AddressesAreAccepted() {
        assertEquals(Boolean.TRUE, scalar("SELECT '2001:db8::1' << '2001:db8::/32'"));
        assertEquals(Boolean.FALSE, scalar("SELECT '2001:db9::1' << '2001:db8::/32'"));
    }

    @Test
    void ipv6ColumnStoresAndFiltersAddresses() {
        execute("CREATE TABLE T_INET6 (ID LONG PRIMARY KEY, IP INET, NET CIDR)");
        execute("INSERT INTO T_INET6 (ID, IP, NET) VALUES "
                + "(1, '2001:db8::1', '2001:db8::/32'), (2, '2001:db9::1', '2001:db9::/32')");
        assertEquals("2001:db8::1", select("SELECT IP FROM T_INET6 WHERE ID = 1").get(0).get("IP"));
        assertEquals("2001:db8::/32", select("SELECT NET FROM T_INET6 WHERE ID = 1").get(0).get("NET"));
        List<Map<String, Object>> rows = select("SELECT ID FROM T_INET6 WHERE IP << '2001:db8::/32' ORDER BY ID");
        assertEquals(1, rows.size());
        assertEquals(1L, rows.get(0).get("ID"));
        assertFalse(select("SELECT ID FROM T_INET6 WHERE IP << 'fd00::/8'").stream()
                .anyMatch(row -> Long.valueOf(1L).equals(row.get("ID"))));
    }

    @Test
    void ipv6NetworksOverlap() {
        assertEquals(Boolean.TRUE, scalar("SELECT '2001:db8::/32' && '2001:db8:1::/48'"));
        assertEquals(Boolean.FALSE, scalar("SELECT '2001:db8::/32' && '2001:db9::/32'"));
    }
}
