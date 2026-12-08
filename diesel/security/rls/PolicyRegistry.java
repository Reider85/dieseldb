package diesel.security.rls;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory registry of row-level security policies and per-table enable
 * flags (prompt4 #119). The engine persists both through the DIESEL_RLS_*
 * system tables and restores them on startup.
 */
public final class PolicyRegistry {

    public static final String POLICIES_TABLE = "DIESEL_RLS_POLICIES";
    public static final String ENABLED_TABLE = "DIESEL_RLS_ENABLED";
    public static final String ID_COLUMN = "ID";
    public static final String POLICY_NAME_COLUMN = "POLICY_NAME";
    public static final String TABLE_NAME_COLUMN = "TABLE_NAME";
    public static final String COMMAND_COLUMN = "COMMAND";
    public static final String EXPRESSION_COLUMN = "EXPRESSION";
    public static final String KIND_COLUMN = "KIND";

    private final Map<String, RowLevelSecurityPolicy> policies = new ConcurrentHashMap<>();
    private final Set<String> enabledTables = ConcurrentHashMap.newKeySet();

    public void register(RowLevelSecurityPolicy policy) {
        policies.put(policy.key(), policy);
    }

    public void remove(String table, RowLevelSecurityPolicy.Command command, String name) {
        policies.remove(RowLevelSecurityPolicy.key(table, command, name));
    }

    /** Removes every command's policy with this name on the table. Returns how many were removed. */
    public int removeByName(String table, String name) {
        if (table == null || name == null) {
            return 0;
        }
        String upper = RowLevelSecurityPolicy.upper(table);
        String upperName = RowLevelSecurityPolicy.upper(name);
        List<String> victims = new ArrayList<>();
        for (Map.Entry<String, RowLevelSecurityPolicy> entry : policies.entrySet()) {
            RowLevelSecurityPolicy policy = entry.getValue();
            if (upper.equals(RowLevelSecurityPolicy.upper(policy.getTable()))
                    && upperName.equals(RowLevelSecurityPolicy.upper(policy.getName()))) {
                victims.add(entry.getKey());
            }
        }
        for (String key : victims) {
            policies.remove(key);
        }
        return victims.size();
    }

    /**
     * Policies of the given command plus every FOR ALL policy on the table,
     * sorted by name so the generated expression is stable.
     */
    public List<RowLevelSecurityPolicy> policiesFor(String table,
                                                     RowLevelSecurityPolicy.Command command) {
        if (table == null || command == null) {
            return List.of();
        }
        String prefix = RowLevelSecurityPolicy.upper(table) + '\u0000';
        List<RowLevelSecurityPolicy> matches = new ArrayList<>();
        for (Map.Entry<String, RowLevelSecurityPolicy> entry : policies.entrySet()) {
            if (!entry.getKey().startsWith(prefix)) {
                continue;
            }
            RowLevelSecurityPolicy policy = entry.getValue();
            if (policy.getCommand() == command || policy.getCommand() == RowLevelSecurityPolicy.Command.ALL) {
                matches.add(policy);
            }
        }
        matches.sort((a, b) -> a.getName().compareToIgnoreCase(b.getName()));
        return List.copyOf(matches);
    }

    public List<RowLevelSecurityPolicy> allPolicies() {
        List<RowLevelSecurityPolicy> all = new ArrayList<>(policies.values());
        all.sort((a, b) -> a.key().compareTo(b.key()));
        return List.copyOf(all);
    }

    public boolean isEnabled(String table) {
        return table != null && enabledTables.contains(RowLevelSecurityPolicy.upper(table));
    }

    public void setEnabled(String table, boolean enabled) {
        if (table == null) {
            return;
        }
        if (enabled) {
            enabledTables.add(RowLevelSecurityPolicy.upper(table));
        } else {
            enabledTables.remove(RowLevelSecurityPolicy.upper(table));
        }
    }

    public Set<String> enabledTables() {
        return Set.copyOf(enabledTables);
    }

    public boolean hasTable(String table) {
        String upper = RowLevelSecurityPolicy.upper(table);
        return enabledTables.contains(upper)
                || policies.keySet().stream().anyMatch(key -> key.startsWith(upper + '\u0000'));
    }

    public void dropTable(String table) {
        String upper = RowLevelSecurityPolicy.upper(table);
        enabledTables.remove(upper);
        policies.keySet().removeIf(key -> key.startsWith(upper + '\u0000'));
    }

    public void loadPolicies(Collection<RowLevelSecurityPolicy> rows) {
        policies.clear();
        for (RowLevelSecurityPolicy policy : rows) {
            register(policy);
        }
    }

    public void loadEnabled(Collection<String> tables) {
        enabledTables.clear();
        Set<String> upper = new LinkedHashSet<>();
        for (String table : tables) {
            upper.add(RowLevelSecurityPolicy.upper(table));
        }
        enabledTables.addAll(upper);
    }

    public boolean isEmpty() {
        return policies.isEmpty() && enabledTables.isEmpty();
    }
}
