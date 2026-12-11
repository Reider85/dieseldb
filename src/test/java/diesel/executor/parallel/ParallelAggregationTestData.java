package diesel.executor.parallel;

import diesel.Database;
import diesel.Table;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class ParallelAggregationTestData {

    static final int ROWS = 2000;
    static final String CREATE = "CREATE TABLE PAGG (ID INTEGER, VAL DOUBLE, GRP STRING)";

    private ParallelAggregationTestData() {
        throw new AssertionError("Utility class, do not instantiate");
    }

    static void seed(Database database) {
        Table table = database.getTable("PAGG");
        List<Map<String, Object>> rows = new ArrayList<>(ROWS);
        for (int i = 1; i <= ROWS; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("ID", i);
            row.put("VAL", i == 7 || i == 101 ? null : i / 2.0d);
            row.put("GRP", "g" + (i % 8));
            rows.add(row);
        }
        table.bulkInsert(rows);
        database.executeQuery("DELETE FROM PAGG WHERE ID = 3", null);
    }

    static void restore(String key, String value) {
        if (value == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, value);
        }
    }
}
