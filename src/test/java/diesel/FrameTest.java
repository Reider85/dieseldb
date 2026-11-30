package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Tag("query")
class FrameTest {

    private static final long[] IDS = {1, 2, 3, 4, 5, 6};
    private static final int[] DEPTS = {0, 0, 0, 1, 1, 1};
    private static final long[] DAYS = {1, 3, 6, 1, 4, 6};
    private static final long[][] MEASURES = {
            {1, 100, 10, 5}, {2, 200, 20, 6}, {3, 300, 30, 7},
            {4, 400, 40, 8}, {5, 500, 50, 9}, {6, 600, 60, 10}
    };
    private static final String[] COLUMNS = {"qty", "price", "discount", "tax"};
    private static final String[] FUNCTIONS = {"SUM", "AVG", "COUNT", "MIN", "MAX"};

    @TempDir
    Path tempDir;

    private Database database;

    private static Stream<Arguments> frames() {
        return Stream.of(
                Arguments.of("A", "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"),
                Arguments.of("B", "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW"),
                Arguments.of("C", "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING"),
                Arguments.of("D", "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING"),
                Arguments.of("E", "RANGE BETWEEN 1 PRECEDING AND CURRENT ROW")
        );
    }

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE TS_FRAME (id LONG PRIMARY KEY, dept STRING, day LONG, "
                + "qty LONG, price LONG, discount LONG, tax LONG)", null);
        for (int i = 0; i < IDS.length; i++) {
            String dept = DEPTS[i] == 0 ? "IT" : "HR";
            database.executeQuery("INSERT INTO TS_FRAME (id, dept, day, qty, price, discount, tax) VALUES ("
                    + IDS[i] + ", '" + dept + "', " + DAYS[i] + ", " + MEASURES[i][0] + ", "
                    + MEASURES[i][1] + ", " + MEASURES[i][2] + ", " + MEASURES[i][3] + ")", null);
        }
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @ParameterizedTest
    @MethodSource("frames")
    void everyAggregateAndMeasureMatchesReferenceForEveryFrame(String frameId, String frameClause) {
        for (int columnIndex = 0; columnIndex < COLUMNS.length; columnIndex++) {
            String column = COLUMNS[columnIndex];
            StringBuilder sql = new StringBuilder("SELECT id");
            for (String function : FUNCTIONS) {
                sql.append(", ").append(function).append('(').append(column)
                        .append(") OVER (PARTITION BY dept ORDER BY day ").append(frameClause)
                        .append(") AS ").append(function.toLowerCase()).append('_').append(column);
            }
            sql.append(" FROM TS_FRAME");
            List<Map<String, Object>> rows = select(sql.toString());
            assertEquals(6, rows.size(), "frame=" + frameId + " column=" + column);
            Map<Long, Map<String, Object>> byId = new HashMap<>();
            for (Map<String, Object> row : rows) {
                byId.put(((Number) row.get("id")).longValue(), row);
            }
            for (int rowIndex = 0; rowIndex < IDS.length; rowIndex++) {
                int[] bounds = bounds(frameId, rowIndex);
                for (int functionIndex = 0; functionIndex < FUNCTIONS.length; functionIndex++) {
                    String alias = FUNCTIONS[functionIndex].toLowerCase() + '_' + column;
                    long expected = reference(frameId, rowIndex, bounds, columnIndex, functionIndex);
                    assertEquals(expected, ((Number) byId.get(IDS[rowIndex]).get(alias)).longValue(),
                            "frame=" + frameId + " row=" + IDS[rowIndex] + " " + alias);
                }
            }
        }
    }

    private static int[] bounds(String frameId, int rowIndex) {
        int partitionStart = DEPTS[rowIndex] == 0 ? 0 : 3;
        int i = rowIndex - partitionStart;
        return switch (frameId) {
            case "A" -> new int[]{0, i + 1};
            case "B" -> new int[]{Math.max(0, i - 1), i + 1};
            case "C" -> new int[]{Math.max(0, i - 1), Math.min(3, i + 2)};
            case "D" -> new int[]{i, 3};
            default -> {
                int global = rowIndex;
                while (global > partitionStart && DAYS[global - 1] >= DAYS[rowIndex] - 1) {
                    global--;
                }
                yield new int[]{global - partitionStart, i + 1};
            }
        };
    }

    private static long reference(String frameId, int rowIndex, int[] bounds, int columnIndex,
                                  int functionIndex) {
        int[] partition = DEPTS[rowIndex] == 0 ? new int[]{0, 1, 2} : new int[]{3, 4, 5};
        int low = bounds[0];
        int high = bounds[1];
        long sum = 0;
        long count = 0;
        long minimum = Long.MAX_VALUE;
        long maximum = Long.MIN_VALUE;
        for (int i = low; i < high; i++) {
            long value = MEASURES[partition[i]][columnIndex];
            sum += value;
            count++;
            minimum = Math.min(minimum, value);
            maximum = Math.max(maximum, value);
        }
        return switch (functionIndex) {
            case 0 -> sum;
            case 1 -> count == 0 ? 0 : sum / count;
            case 2 -> count;
            case 3 -> minimum;
            default -> maximum;
        };
    }

    private List<Map<String, Object>> select(String sql) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) database.executeQuery(sql, null);
        return rows;
    }
}
