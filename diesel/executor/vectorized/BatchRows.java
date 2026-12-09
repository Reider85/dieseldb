package diesel.executor.vectorized;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

final class BatchRows {

    private BatchRows() {
    }

    static Map<String, Object> of(Batch batch, int row) {
        Map<String, Object> values = new LinkedHashMap<>();
        for (String name : batch.columnNames()) {
            values.put(name, batch.column(name).getObject(row));
        }
        return values;
    }
}
