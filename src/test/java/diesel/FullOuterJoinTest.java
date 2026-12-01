package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Tag("query")
public class FullOuterJoinTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE FO_L (L_ID LONG PRIMARY KEY, L_NAME STRING)", null);
        database.executeQuery("CREATE TABLE FO_R (R_ID LONG PRIMARY KEY, L_ID LONG, R_NAME STRING)", null);

        List<Map<String, Object>> leftRows = new ArrayList<>();
        for (int i = 1; i <= 100; i++) {
            Map<String, Object> row = new HashMap<>();
            row.put("L_ID", (long) i);
            row.put("L_NAME", "L" + i);
            leftRows.add(row);
        }
        List<Map<String, Object>> rightRows = new ArrayList<>();
        for (int i = 1; i <= 80; i++) {
            Map<String, Object> row = new HashMap<>();
            row.put("R_ID", (long) i);
            row.put("L_ID", (long) (i <= 50 ? i : 100 + i));
            row.put("R_NAME", "R" + i);
            rightRows.add(row);
        }
        database.getTable("FO_L").bulkInsert(leftRows);
        database.getTable("FO_R").bulkInsert(rightRows);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String joinKeywords, String onClause) {
        return (List<Map<String, Object>>) database.executeQuery(
                "SELECT FO_L.L_ID AS LKEY, FO_R.R_ID AS RKEY FROM FO_L " + joinKeywords
                        + " JOIN FO_R ON " + onClause, null);
    }

    @Test
    void fullOuterJoinKeepsBothSides() {
        assertEquals(130, select("FULL OUTER", "FO_L.L_ID = FO_R.L_ID").size());
    }

    @Test
    void fullJoinSynonymKeepsBothSides() {
        assertEquals(130, select("FULL", "FO_L.L_ID = FO_R.L_ID").size());
    }

    @Test
    void fullOuterJoinWithOrOnConditionKeepsBothSides() {
        assertEquals(130, select("FULL OUTER",
                "FO_L.L_ID = FO_R.L_ID OR FO_L.L_NAME = FO_R.R_NAME").size());
    }
}
