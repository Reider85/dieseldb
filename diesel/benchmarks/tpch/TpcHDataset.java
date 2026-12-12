package diesel.benchmarks.tpch;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** In-memory snapshot of the eight TPC-H relations produced by the generator. */
public final class TpcHDataset {

    private final Map<String, List<Map<String, Object>>> tables;

    public TpcHDataset(Map<String, List<Map<String, Object>>> tables) {
        Map<String, List<Map<String, Object>>> copy = new LinkedHashMap<>();
        for (Map.Entry<String, List<Map<String, Object>>> e : tables.entrySet()) {
            copy.put(e.getKey().toUpperCase(Locale.ROOT), List.copyOf(e.getValue()));
        }
        this.tables = Collections.unmodifiableMap(copy);
    }

    public static List<String> tableNames() {
        return List.of("REGION", "NATION", "PART", "SUPPLIER", "PARTSUPP",
                "CUSTOMER", "ORDERS", "LINEITEM");
    }

    public Map<String, List<Map<String, Object>>> tables() {
        return tables;
    }

    public List<Map<String, Object>> table(String name) {
        List<Map<String, Object>> rows = tables.get(name.toUpperCase(Locale.ROOT));
        return rows == null ? List.of() : rows;
    }
}
