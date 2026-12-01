package diesel.join;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

public final class LateralJoinExecutor {

    private LateralJoinExecutor() {}

    public static List<Map<String, Map<String, Object>>> execute(
            List<Map<String, Map<String, Object>>> outerRows,
            String alias,
            Function<Map<String, Object>, List<Map<String, Object>>> innerRowSupplier) {
        List<Map<String, Map<String, Object>>> result = new ArrayList<>();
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
            if (innerRows == null) {
                continue;
            }
            for (Map<String, Object> innerRow : innerRows) {
                Map<String, Map<String, Object>> joined = new HashMap<>(outerRow);
                joined.put(alias, innerRow);
                result.add(joined);
            }
        }
        return result;
    }
}
