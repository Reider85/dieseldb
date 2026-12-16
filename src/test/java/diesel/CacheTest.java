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
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class CacheTest {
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

    @Test
    void oneThousandValuesWithCacheOneHundredUseTenRefills() {
        database.executeQuery("CREATE SEQUENCE cache_seq START 1 INCREMENT 1 CACHE 100", null);
        for (long expected = 1; expected <= 1000; expected++) {
            assertEquals(expected, next("cache_seq"));
        }
        long refills = database.getSequenceManager().getRefillCount();
        long persists = database.getSequenceManager().getDiskPersistCount();
        assertEquals(10L, refills);
        assertEquals(11L, persists);
        assertTrue(refills < 1000L);
    }

    @Test
    void cacheOnePersistsEveryValue() {
        database.executeQuery("CREATE SEQUENCE nocache_seq START 1 INCREMENT 1 CACHE 1", null);
        for (long expected = 1; expected <= 5; expected++) {
            assertEquals(expected, next("nocache_seq"));
        }
        assertEquals(5L, database.getSequenceManager().getRefillCount());
    }

    private long next(String name) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(
                "SELECT NEXTVAL('" + name + "')", null);
        return ((Number) rows.get(0).values().iterator().next()).longValue();
    }
}
