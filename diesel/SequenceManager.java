package diesel;

import diesel.security.Session;
import diesel.sequence.Sequence;
import diesel.sequence.SequenceCache;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public final class SequenceManager {
    public static final ThreadLocal<SequenceManager> CURRENT = new ThreadLocal<>();
    private static final ThreadLocal<Map<String, Long>> CURRVAL =
            ThreadLocal.withInitial(ConcurrentHashMap::new);

    private final Database database;
    private final Map<String, Sequence> sequences =
            new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    private final Map<String, SequenceCache> caches = new ConcurrentHashMap<>();
    private final AtomicLong diskPersists = new AtomicLong();
    private boolean dirty;

    public record Snapshot(Map<String, Object> row, Long currValue) implements Serializable {
    }

    public SequenceManager(Database database) {
        this.database = database;
    }

    public Object create(CreateSequenceQuery query) {
        Sequence sequence = new Sequence(query.getName(), query.getStartValue(),
                query.getIncrement(), query.getMinValue(), query.getMaxValue(),
                query.isCycle(), query.getCacheSize());
        if (sequences.containsKey(sequence.getName())) {
            throw new IllegalArgumentException("Sequence '" + sequence.getName() + "' already exists");
        }
        sequences.put(sequence.getName(), sequence);
        persist();
        return "Sequence created successfully";
    }

    public long nextVal(String name) {
        Sequence sequence = lookup(name);
        SequenceCache cache = caches.computeIfAbsent(sequence.getName(),
                key -> new SequenceCache(sequence, this::persist));
        long value = cache.nextValue();
        recordCurrVal(sequence.getName(), value);
        return value;
    }

    public long currVal(String name) {
        Sequence sequence = lookup(name);
        Session session = CurrentUserContext.currentSession();
        Long value = session != null
                ? session.getSequenceValue(sequence.getName())
                : CURRVAL.get().get(currKey(sequence.getName()));
        if (value == null) {
            throw new IllegalArgumentException("CURRVAL for sequence '" + sequence.getName()
                    + "' requires a prior NEXTVAL in this session");
        }
        return value;
    }

    public boolean hasSequence(String name) {
        return name != null && sequences.containsKey(name);
    }

    public Snapshot capture(String name) {
        Sequence sequence = lookup(name);
        Session session = CurrentUserContext.currentSession();
        Long value = session != null
                ? session.getSequenceValue(sequence.getName())
                : CURRVAL.get().get(currKey(sequence.getName()));
        return new Snapshot(new HashMap<>(sequence.toRow()), value);
    }

    public void drop(String name, boolean persistNow) {
        Sequence sequence = lookup(name);
        sequences.remove(sequence.getName());
        caches.remove(sequence.getName());
        clearCurrVal(sequence.getName());
        if (persistNow) {
            persist();
        } else {
            dirty = true;
        }
    }

    public void restore(Snapshot snapshot) {
        Sequence sequence = Sequence.fromRow(snapshot.row());
        if (sequence == null) {
            return;
        }
        sequences.put(sequence.getName(), sequence);
        caches.remove(sequence.getName());
        if (snapshot.currValue() != null) {
            Session session = CurrentUserContext.currentSession();
            if (session != null) {
                session.recordSequenceValue(sequence.getName(), snapshot.currValue());
            } else {
                CURRVAL.get().put(currKey(sequence.getName()), snapshot.currValue());
            }
        }
        persist();
    }

    public void persistIfDirty() {
        if (dirty) {
            persist();
        }
    }

    private void clearCurrVal(String name) {
        Session session = CurrentUserContext.currentSession();
        if (session != null) {
            session.clearSequenceValue(name);
        } else {
            Map<String, Long> currVals = CURRVAL.get();
            currVals.remove(currKey(name));
            if (currVals.isEmpty()) {
                CURRVAL.remove();
            }
        }
    }

    private Sequence lookup(String name) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("Sequence name is required");
        }
        Sequence sequence = sequences.get(name.trim());
        if (sequence == null) {
            throw new IllegalArgumentException("Sequence '" + name + "' not found");
        }
        return sequence;
    }

    private void recordCurrVal(String name, long value) {
        Session session = CurrentUserContext.currentSession();
        if (session != null) {
            session.recordSequenceValue(name, value);
        } else {
            CURRVAL.get().put(currKey(name), value);
        }
    }

    private String currKey(String name) {
        return System.identityHashCode(database) + '\u0000' + name.toLowerCase(java.util.Locale.ROOT);
    }

    public long getDiskPersistCount() {
        return diskPersists.get();
    }

    public long getRefillCount() {
        long total = 0;
        for (SequenceCache cache : caches.values()) {
            total += cache.getRefillCount();
        }
        return total;
    }

    public void loadFromSystemTable() {
        Table table = database.findTable(Sequence.TABLE);
        if (table == null) {
            return;
        }
        sequences.clear();
        caches.clear();
        for (Map<String, Object> row : table.getLiveRows()) {
            Sequence sequence = Sequence.fromRow(row);
            if (sequence != null) {
                sequences.put(sequence.getName(), sequence);
            }
        }
    }

    private void persist() {
        Table table = database.ensureSequenceTable();
        List<Map<String, Object>> rows = new ArrayList<>();
        for (Sequence sequence : sequences.values()) {
            rows.add(sequence.toRow());
        }
        table.replaceRowsAtomically(rows);
        table.saveToFile(Sequence.TABLE);
        diskPersists.incrementAndGet();
        dirty = false;
    }
}
