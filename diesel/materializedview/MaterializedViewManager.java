package diesel.materializedview;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Registry of materialized views: maps each view name to the SELECT text that
 * defines its contents. The registry is restored from the catalog on startup
 * so {@code REFRESH MATERIALIZED VIEW} keeps working after a restart.
 */
public final class MaterializedViewManager {

    private final Map<String, String> definitions = new ConcurrentHashMap<>();

    /** Registers (or replaces) the defining SELECT of a materialized view. */
    public void register(String viewName, String selectSql) {
        definitions.put(key(viewName), selectSql);
    }

    /** Returns the defining SELECT, or {@code null} when the name is not a view. */
    public String getDefinition(String viewName) {
        return definitions.get(key(viewName));
    }

    /** True when the name is registered as a materialized view. */
    public boolean isMaterializedView(String viewName) {
        return viewName != null && definitions.containsKey(key(viewName));
    }

    /** Forgets a dropped view. */
    public void remove(String viewName) {
        if (viewName != null) {
            definitions.remove(key(viewName));
        }
    }

    /** Snapshot of all registered definitions, keyed by catalog table name. */
    public Map<String, String> getDefinitions() {
        return new HashMap<>(definitions);
    }

    private static String key(String viewName) {
        return viewName == null ? "" : viewName.trim().toUpperCase(Locale.ROOT);
    }
}
