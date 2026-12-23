package diesel.trigger;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/** Registry of trigger definitions, keyed by table name (prompt4 #97). */
public final class TriggerManager {
    private final ConcurrentHashMap<String, CopyOnWriteArrayList<Trigger>> byTable =
            new ConcurrentHashMap<>();

    public void register(Trigger trigger) {
        Objects.requireNonNull(trigger, "trigger");
        CopyOnWriteArrayList<Trigger> list = byTable.computeIfAbsent(
                key(trigger.getTableName()), ignored -> new CopyOnWriteArrayList<>());
        list.removeIf(existing -> existing.getName().equalsIgnoreCase(trigger.getName()));
        list.add(trigger);
    }

    public Trigger drop(String tableName, String triggerName, boolean ifExists) {
        List<String> candidates = new ArrayList<>();
        if (tableName != null) {
            candidates.add(tableName);
        } else {
            candidates.addAll(byTable.keySet());
        }
        for (String candidate : candidates) {
            Trigger dropped = dropFromTable(candidate, triggerName);
            if (dropped != null) {
                return dropped;
            }
        }
        if (ifExists) {
            return null;
        }
        throw new IllegalArgumentException("Trigger " + triggerName + " does not exist"
                + (tableName == null ? "" : " on table " + tableName));
    }

    private Trigger dropFromTable(String candidate, String triggerName) {
        CopyOnWriteArrayList<Trigger> list = byTable.get(key(candidate));
        if (list == null) {
            return null;
        }
        for (Trigger trigger : list) {
            if (trigger.getName().equalsIgnoreCase(triggerName)) {
                list.remove(trigger);
                if (list.isEmpty()) {
                    byTable.remove(key(candidate), list);
                }
                return trigger;
            }
        }
        return null;
    }

    public List<Trigger> forTable(String tableName) {
        if (tableName == null) {
            return List.of();
        }
        CopyOnWriteArrayList<Trigger> list = byTable.get(key(tableName));
        return list == null ? List.of() : new ArrayList<>(list);
    }

    public List<Trigger> all() {
        List<Trigger> result = new ArrayList<>();
        for (CopyOnWriteArrayList<Trigger> list : byTable.values()) {
            result.addAll(list);
        }
        return result;
    }

    public void clearTable(String tableName) {
        byTable.remove(key(tableName));
    }

    public void clear() {
        byTable.clear();
    }

    private static String key(String tableName) {
        return tableName.toUpperCase(Locale.ROOT);
    }
}
