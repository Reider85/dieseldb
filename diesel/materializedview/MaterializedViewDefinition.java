package diesel.materializedview;

import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Complete definition of a materialized view: the defining SELECT plus the
 * refresh policy and the delta cursor (prompt4 #95).
 */
public final class MaterializedViewDefinition {

    private final String viewName;
    private final String selectSql;
    private final RefreshPolicy policy;
    private final String refreshInterval;
    private final Set<String> sourceTables;
    private volatile long lastRefreshCsn;

    public MaterializedViewDefinition(String viewName, String selectSql) {
        this(viewName, selectSql, RefreshPolicy.MANUAL, null);
    }

    public MaterializedViewDefinition(String viewName, String selectSql,
                                      RefreshPolicy policy, String refreshInterval) {
        if (viewName == null || selectSql == null || policy == null) {
            throw new IllegalArgumentException("Materialized view definition requires name, SELECT and policy");
        }
        if (policy == RefreshPolicy.EVERY) {
            RefreshInterval.toMillis(refreshInterval);
        }
        this.viewName = viewName;
        this.selectSql = selectSql;
        this.policy = policy;
        this.refreshInterval = refreshInterval;
        this.sourceTables = extractSourceTables(selectSql);
    }

    public String getViewName() {
        return viewName;
    }

    public String getSelectSql() {
        return selectSql;
    }

    public RefreshPolicy getPolicy() {
        return policy;
    }

    public String getRefreshInterval() {
        return refreshInterval;
    }

    public long getLastRefreshCsn() {
        return lastRefreshCsn;
    }

    public void setLastRefreshCsn(long lastRefreshCsn) {
        this.lastRefreshCsn = lastRefreshCsn;
    }

    /** Names of the tables read by the defining SELECT, upper-cased. */
    public Set<String> getSourceTables() {
        return sourceTables;
    }

    /** True when the named table is read by this view's defining SELECT. */
    public boolean readsTable(String tableName) {
        return tableName != null && sourceTables.contains(key(tableName));
    }

    private static Set<String> extractSourceTables(String selectSql) {
        Set<String> tables = new LinkedHashSet<>();
        Matcher matcher = Pattern.compile("\\b(?:FROM|JOIN)\\s+([A-Za-z_][A-Za-z0-9_$]*)",
                Pattern.CASE_INSENSITIVE).matcher(selectSql);
        while (matcher.find()) {
            tables.add(matcher.group(1).toUpperCase(Locale.ROOT));
        }
        return Set.copyOf(tables);
    }

    /** Catalog key for this view name. */
    public String key() {
        return key(viewName);
    }

    /** Upper-case catalog key, shared with {@link MaterializedViewManager}. */
    public static String key(String viewName) {
        return viewName == null ? "" : viewName.trim().toUpperCase(Locale.ROOT);
    }
}
