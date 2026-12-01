package diesel.join;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

public final class OuterApplyExecutor {

    private OuterApplyExecutor() {}

    public static List<Map<String, Map<String, Object>>> execute(
            List<Map<String, Map<String, Object>>> outerRows,
            String alias,
            Function<Map<String, Object>, List<Map<String, Object>>> innerRowSupplier,
            Collection<String> declaredColumns) {
        List<PendingRow> pending = new ArrayList<>(outerRows.size());
        Set<String> observedColumns = new LinkedHashSet<>();
        for (Map<String, Map<String, Object>> outerRow : outerRows) {
            Map<String, Object> flatOuter = new HashMap<>();
            for (Map.Entry<String, Map<String, Object>> part : outerRow.entrySet()) {
                Map<String, Object> values = part.getValue();
                if (values != null) {
                    for (Map.Entry<String, Object> value : values.entrySet()) {
                        flatOuter.put(part.getKey() + "." + value.getKey(), value.getValue());
                    }
                }
            }
            List<Map<String, Object>> innerRows = innerRowSupplier.apply(flatOuter);
            if (innerRows != null) {
                for (Map<String, Object> innerRow : innerRows) {
                    if (innerRow != null) {
                        observedColumns.addAll(innerRow.keySet());
                    }
                }
            }
            pending.add(new PendingRow(outerRow, innerRows));
        }

        Set<String> columns = new LinkedHashSet<>();
        if (declaredColumns != null) {
            columns.addAll(declaredColumns);
        }
        columns.addAll(observedColumns);

        List<Map<String, Map<String, Object>>> result = new ArrayList<>();
        for (PendingRow row : pending) {
            if (row.innerRows == null || row.innerRows.isEmpty()) {
                Map<String, Map<String, Object>> joined = new HashMap<>(row.outerRow);
                Map<String, Object> nullRow = new HashMap<>(columns.size());
                for (String column : columns) {
                    nullRow.put(column, null);
                }
                joined.put(alias, nullRow);
                result.add(joined);
            } else {
                for (Map<String, Object> innerRow : row.innerRows) {
                    Map<String, Map<String, Object>> joined = new HashMap<>(row.outerRow);
                    joined.put(alias, innerRow);
                    result.add(joined);
                }
            }
        }
        return result;
    }

    private record PendingRow(Map<String, Map<String, Object>> outerRow,
                              List<Map<String, Object>> innerRows) {}
}
