package diesel;

import diesel.types.UuidType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class UuidV7Test {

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

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql) {
        return (List<Map<String, Object>>) database.executeQuery(sql, null);
    }

    @Test
    void uuidv7HasVersionSevenAndCurrentTimestamp() {
        UUID value = UUID.fromString(String.valueOf(select("SELECT uuidv7() AS u").get(0).get("u")));
        assertTrue(UuidType.isV7(value), "expected v7 UUID, got " + value);
        long before = System.currentTimeMillis();
        long generated = UuidType.epochMillis(value);
        long after = System.currentTimeMillis();
        assertTrue(generated >= before - 1000 && generated <= after + 1000,
                "timestamp " + generated + " outside [" + before + ", " + after + "]");
    }

    @Test
    void aliasFunctionAlsoReturnsV7() {
        UUID value = UUID.fromString(String.valueOf(select("SELECT gen_random_uuid_v7() AS u").get(0).get("u")));
        assertTrue(UuidType.isV7(value));
    }

    @Test
    void generatedValuesAreTimeOrdered() {
        database.executeQuery("CREATE TABLE V7_T (ID LONG PRIMARY KEY)", null);
        StringBuilder insert = new StringBuilder("INSERT INTO V7_T (ID) VALUES ");
        for (int i = 0; i < 50; i++) {
            if (i > 0) {
                insert.append(',');
            }
            insert.append('(').append(i + 1).append(')');
        }
        database.executeQuery(insert.toString(), null);
        List<Map<String, Object>> rows = select("SELECT uuidv7() AS u FROM V7_T");
        assertEquals(50, rows.size());
        List<String> values = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            String text = String.valueOf(row.get("u"));
            assertTrue(UuidType.isV7(UUID.fromString(text)));
            values.add(text);
        }
        List<String> sorted = new ArrayList<>(values);
        sorted.sort(String::compareTo);
        assertEquals(sorted, values, "v7 UUIDs must sort by creation time");
    }

    @Test
    void manyValuesInSameMillisecondStayStrictlyOrdered() {
        long fixedTimestamp = 1_700_000_000_000L;
        UUID previous = UuidType.timeOrderedV7(fixedTimestamp);
        for (int i = 1; i < 5_000; i++) {
            UUID current = UuidType.timeOrderedV7(fixedTimestamp);
            assertTrue(previous.compareTo(current) < 0,
                    "UUID " + current + " must sort after " + previous + " within one millisecond");
            previous = current;
        }
    }
}
