package diesel.materializedview;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import diesel.Database;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Persistent row-level delta journal for materialized views (prompt4 #95).
 *
 * <p>One record is appended per changed source row on COMMIT; consumers track a
 * CSN cursor per view. The journal is append-only (one Base64-encoded Java
 * serialization per line) so appending stays O(changed rows), with pruning once
 * every registered view has consumed a record.
 */
public final class MaterializedViewDeltaJournal {
    private static final Logger LOGGER = LoggerFactory.getLogger(MaterializedViewDeltaJournal.class);


    /** A single source-row change: before/after images and the transaction CSN. */
    public static final class Record implements Serializable {
        private static final long serialVersionUID = 1L;

        private final long seq;
        private final long csn;
        private final String table;
        private final String operation;
        private final String rowKey;
        private final Map<String, Serializable> before;
        private final Map<String, Serializable> after;

        public Record(long seq, long csn, String table, String operation,
                      String rowKey, Map<String, Object> before, Map<String, Object> after) {
            this.seq = seq;
            this.csn = csn;
            this.table = table;
            this.operation = operation;
            this.rowKey = rowKey;
            this.before = serializableMap(before);
            this.after = serializableMap(after);
        }

        @SuppressWarnings("unchecked")
        private static Map<String, Serializable> serializableMap(Map<String, Object> values) {
            return values == null ? null : (Map<String, Serializable>) (Map<?, ?>) values;
        }

        @SuppressWarnings("unchecked")
        private static Map<String, Object> objectMap(Map<String, Serializable> values) {
            return values == null ? null : (Map<String, Object>) (Map<?, ?>) values;
        }

        public long getSeq() { return seq; }
        public long getCsn() { return csn; }
        public String getTable() { return table; }
        public String getOperation() { return operation; }
        public String getRowKey() { return rowKey; }
        public Map<String, Object> getBefore() { return objectMap(before); }
        public Map<String, Object> getAfter() { return objectMap(after); }
    }

    private final Database database;
    private final AtomicLong sequence = new AtomicLong();
    private final List<Record> records = new ArrayList<>();
    private boolean loaded;

    public MaterializedViewDeltaJournal(Database database) {
        this.database = database;
    }

    private Path path() {
        return Paths.get(database.getDataDir(), "mv_delta.journal");
    }

    private synchronized void ensureLoaded() {
        if (loaded) {
            return;
        }
        loaded = true;
        Path file = path();
        if (!Files.exists(file)) {
            return;
        }
        try {
            for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                if (line.isBlank()) {
                    continue;
                }
                byte[] bytes = Base64.getDecoder().decode(line.trim());
                try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
                    Record record = (Record) in.readObject();
                    records.add(record);
                    sequence.accumulateAndGet(record.getSeq(), Math::max);
                }
            }
        } catch (IOException | ClassNotFoundException | IllegalArgumentException e) {
            LOGGER.error("Failed to load materialized view delta journal: {}", e.getMessage());
        }
    }

    /** Appends changes for one commit and flushes them to disk. */
    public synchronized void append(long csn, String table, String operation,
                                    String rowKey, Map<String, Object> before, Map<String, Object> after) {
        ensureLoaded();
        Record record = new Record(sequence.incrementAndGet(), csn, table, operation, rowKey,
                before == null ? null : new java.util.LinkedHashMap<>(before),
                after == null ? null : new java.util.LinkedHashMap<>(after));
        records.add(record);
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
                out.writeObject(record);
            }
            Files.writeString(path(), Base64.getEncoder().encodeToString(bytes.toByteArray()) + "\n",
                    StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            LOGGER.error("Failed to persist materialized view delta: {}", e.getMessage());
        }
    }

    /**
     * Returns unconsumed records of the given view, in commit order.
     *
     * @param sourceTables tables read by the view's defining SELECT
     * @param afterSeq     last journal sequence already applied to the view
     */
    public synchronized List<Record> pending(Set<String> sourceTables, long afterSeq) {
        ensureLoaded();
        List<Record> result = new ArrayList<>();
        for (Record record : records) {
            if (record.getSeq() > afterSeq && sourceTables.contains(record.getTable().toUpperCase(java.util.Locale.ROOT))) {
                result.add(record);
            }
        }
        return result;
    }

    /** True when the journal holds at least one unconsumed change for the view. */
    public synchronized boolean hasPending(Set<String> sourceTables, long afterSeq) {
        return !pending(sourceTables, afterSeq).isEmpty();
    }

    /** Highest journal sequence seen for the given source tables. */
    public synchronized long latestSeq(Set<String> sourceTables) {
        ensureLoaded();
        long latest = 0L;
        for (Record record : records) {
            if (sourceTables.contains(record.getTable().toUpperCase(java.util.Locale.ROOT))) {
                latest = Math.max(latest, record.getSeq());
            }
        }
        return latest;
    }

    /** Removes records already consumed by every view. */
    public synchronized void prune(long safeSeq) {
        ensureLoaded();
        int before = records.size();
        records.removeIf(record -> record.getSeq() <= safeSeq);
        if (records.size() == before) {
            return;
        }
        try {
            StringBuilder rebuilt = new StringBuilder();
            for (Record record : records) {
                ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
                    out.writeObject(record);
                }
                rebuilt.append(Base64.getEncoder().encodeToString(bytes.toByteArray())).append('\n');
            }
            Files.writeString(path(), rebuilt, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        } catch (IOException e) {
            LOGGER.error("Failed to prune materialized view delta journal: {}", e.getMessage());
        }
    }

    /** Distinct source table names present in the journal, upper-cased. */
    public synchronized Set<String> trackedTables() {
        ensureLoaded();
        Set<String> tables = new LinkedHashSet<>();
        for (Record record : records) {
            tables.add(record.getTable().toUpperCase(java.util.Locale.ROOT));
        }
        return tables;
    }
}
