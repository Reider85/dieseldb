package diesel.materializedview;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Registry of materialized views: maps each view name to its definition
 * (defining SELECT, refresh policy and delta cursor). The registry is restored
 * from the catalog on startup so scheduled/ON COMMIT refresh survives restart.
 */
public final class MaterializedViewManager {

    private final Map<String, MaterializedViewDefinition> definitions = new ConcurrentHashMap<>();

    /** Registers a legacy/manual view definition. */
    public void register(String viewName, String selectSql) {
        register(new MaterializedViewDefinition(viewName, selectSql));
    }

    /** Registers (or replaces) the full definition of a materialized view. */
    public void register(MaterializedViewDefinition definition) {
        definitions.put(definition.key(), definition);
    }

    /** Returns the defining SELECT, or {@code null} when the name is not a view. */
    public String getDefinition(String viewName) {
        MaterializedViewDefinition definition = definitions.get(key(viewName));
        return definition == null ? null : definition.getSelectSql();
    }

    /** Returns the full definition, or {@code null} when the name is not a view. */
    public MaterializedViewDefinition getView(String viewName) {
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

    /** Updates the delta cursor of a registered view. */
    public void setLastRefreshCsn(String viewName, long csn) {
        MaterializedViewDefinition definition = definitions.get(key(viewName));
        if (definition != null) {
            definition.setLastRefreshCsn(csn);
        }
    }

    /** All views whose defining SELECT reads the named table. */
    public List<MaterializedViewDefinition> viewsForTable(String tableName) {
        List<MaterializedViewDefinition> result = new ArrayList<>();
        if (tableName == null) {
            return result;
        }
        for (MaterializedViewDefinition definition : definitions.values()) {
            if (definition.readsTable(tableName)) {
                result.add(definition);
            }
        }
        return result;
    }

    /** Snapshot of all registered definitions, keyed by catalog table name. */
    public Map<String, String> getDefinitions() {
        Map<String, String> result = new HashMap<>();
        for (Map.Entry<String, MaterializedViewDefinition> entry : definitions.entrySet()) {
            result.put(entry.getKey(), entry.getValue().getSelectSql());
        }
        return result;
    }

    /** Snapshot of all full definitions. */
    public List<MaterializedViewDefinition> getAllViews() {
        return new ArrayList<>(definitions.values());
    }

    private static String key(String viewName) {
        return viewName == null ? "" : viewName.trim().toUpperCase(Locale.ROOT);
    }
}
