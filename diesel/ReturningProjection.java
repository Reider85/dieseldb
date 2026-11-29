package diesel;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Builds the row list of a DML {@code RETURNING} clause. The projection keeps
 * the requested column order and uses the table's declared column order for
 * {@code RETURNING *}, so the result can be sent directly as a
 * {@code QueryResultMessage} row set.
 */
final class ReturningProjection {
    private ReturningProjection() {
    }

    static Map<String, Object> project(Map<String, Object> row, List<String> columns, Table table) {
        Map<String, Object> projected = new LinkedHashMap<>();
        if (columns.size() == 1 && "*".equals(columns.get(0))) {
            for (String column : table.getColumns()) {
                projected.put(column, row.get(column));
            }
        } else {
            for (String column : columns) {
                projected.put(column, row.get(column));
            }
        }
        return projected;
    }
}
