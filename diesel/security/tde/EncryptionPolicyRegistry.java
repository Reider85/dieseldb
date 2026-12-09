package diesel.security.tde;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** In-memory registry of tablespace encryption policies (prompt4 #125). */
public final class EncryptionPolicyRegistry {

    private final Map<String, EncryptionPolicy> byName = new LinkedHashMap<>();
    private final Map<Long, EncryptionPolicy> byId = new LinkedHashMap<>();

    public synchronized void register(EncryptionPolicy policy) {
        if (policy == null) {
            throw new IllegalArgumentException("policy must not be null");
        }
        byName.put(policy.name().toLowerCase(java.util.Locale.ROOT), policy);
        byId.put(policy.id(), policy);
    }

    public synchronized EncryptionPolicy get(String name) {
        return name == null ? null : byName.get(name.toLowerCase(java.util.Locale.ROOT));
    }

    public synchronized EncryptionPolicy get(long id) {
        return byId.get(id);
    }

    public synchronized boolean contains(String name) {
        return get(name) != null;
    }

    public synchronized boolean remove(String name) {
        EncryptionPolicy removed = byName.remove(name == null ? null : name.toLowerCase(java.util.Locale.ROOT));
        if (removed != null) {
            byId.remove(removed.id());
        }
        return removed != null;
    }

    public synchronized List<EncryptionPolicy> all() {
        return new ArrayList<>(byName.values());
    }

    public synchronized void clear() {
        byName.clear();
        byId.clear();
    }
}
