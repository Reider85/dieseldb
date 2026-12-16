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
import static org.junit.jupiter.api.Assertions.assertThrows;

@Tag("query")
class CreateSequenceTest {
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
    void startWithAndIncrementByAreUsedInOrder() {
        database.executeQuery("CREATE SEQUENCE seq START 10 INCREMENT 5", null);
        assertEquals(10L, next("SELECT NEXTVAL('seq')"));
        assertEquals(15L, next("SELECT NEXTVAL('seq')"));
        assertEquals(20L, next("SELECT NEXTVAL('seq')"));
    }

    @Test
    void quotedAndBareNamesResolveCaseInsensitively() {
        database.executeQuery("CREATE SEQUENCE MySeq START 1 INCREMENT 1", null);
        assertEquals(1L, next("SELECT NEXTVAL('myseq')"));
        assertEquals(2L, next("SELECT NEXTVAL(MySeq)"));
        assertEquals(3L, next("SELECT NEXTVAL(\"MYSEQ\") AS n"));
    }

    @Test
    void defaultStartAndIncrementAreOne() {
        database.executeQuery("CREATE SEQUENCE plain_seq", null);
        assertEquals(1L, next("SELECT NEXTVAL('plain_seq')"));
        assertEquals(2L, next("SELECT NEXTVAL('plain_seq')"));
    }

    @Test
    void currValReturnsLastValueForThisSession() {
        database.executeQuery("CREATE SEQUENCE cur_seq START 7 INCREMENT 3", null);
        assertThrows(IllegalArgumentException.class, () -> database.executeQuery("SELECT CURRVAL('cur_seq')", null));
        assertEquals(7L, next("SELECT NEXTVAL('cur_seq')"));
        assertEquals(10L, next("SELECT NEXTVAL('cur_seq')"));
        assertEquals(10L, next("SELECT CURRVAL('cur_seq')"));
    }

    private long next(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        Object value = rows.get(0).values().iterator().next();
        return ((Number) value).longValue();
    }
}
