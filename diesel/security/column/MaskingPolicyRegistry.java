package diesel.security.column;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory registry of column masking policies (prompt4 #122). The engine
 * persists them in {@code DIESEL_MASKING_POLICIES} and restores them on
 * startup. Policies are indexed by table and column so the SELECT result
 * hook costs one map lookup per projected column.
 */
public final class MaskingPolicyRegistry {

    private final Map<String, Map<String, List<MaskingPolicy>>> policies = new ConcurrentHashMap<>();

    public void register(MaskingPolicy policy) {
        String columnKey = MaskingPolicy.upper(policy.getColumn());
        policies.computeIfAbsent(MaskingPolicy.upper(policy.getTable()), ignored -> new ConcurrentHashMap<>())
                .compute(columnKey, (key, existing) -> {
                    List<MaskingPolicy> forColumn = existing == null ? new ArrayList<>() : new ArrayList<>(existing);
                    forColumn.removeIf(candidate -> candidate.getName().equalsIgnoreCase(policy.getName()));
                    forColumn.add(policy);
                    forColumn.sort((a, b) -> a.getName().compareToIgnoreCase(b.getName()));
                    return List.copyOf(forColumn);
                });
    }

    public boolean isEmpty() {
        return policies.isEmpty();
    }

    public boolean hasTable(String table) {
        return table != null && policies.containsKey(MaskingPolicy.upper(table));
    }

    public List<MaskingPolicy> policiesFor(String table, String column) {
        if (table == null || column == null) {
            return List.of();
        }
        Map<String, List<MaskingPolicy>> byColumn = policies.get(MaskingPolicy.upper(table));
        if (byColumn == null) {
            return List.of();
        }
        List<MaskingPolicy> matches = byColumn.get(MaskingPolicy.upper(column));
        return matches == null ? List.of() : matches;
    }

    public Collection<MaskingPolicy> allPolicies() {
        List<MaskingPolicy> all = new ArrayList<>();
        for (Map<String, List<MaskingPolicy>> byColumn : policies.values()) {
            for (List<MaskingPolicy> forColumn : byColumn.values()) {
                all.addAll(forColumn);
            }
        }
        all.sort((a, b) -> a.key().compareTo(b.key()));
        return List.copyOf(all);
    }

    public void loadPolicies(Collection<MaskingPolicy> loaded) {
        policies.clear();
        for (MaskingPolicy policy : loaded) {
            register(policy);
        }
    }

    public void dropTable(String table) {
        if (table != null) {
            policies.remove(MaskingPolicy.upper(table));
        }
    }
}
