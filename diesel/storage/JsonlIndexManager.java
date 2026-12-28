package diesel.storage;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import diesel.ErrorMessages;
import diesel.storage.json.JsonPathResolver;
import diesel.storage.json.JsonParserConfig;
import diesel.storage.json.JsonPathResolver.SchemaIndex;

/**
 * Index management for the JSONL storage backend (prompt 53). Built directly
 * on the prompt-25 target architecture instead of inheriting the delimited
 * manager's pre-prompt-25 behaviour:
 * <ul>
 * <li>a <em>stable, monotonic</em> {@code rowId} is assigned once per row and
 * never reused while the row lives; primary-key and secondary indexes map
 * {@code key -&gt; rowId} ({@link TreeMap}s, {@code O(log n)} lookups and range
 * scans);</li>
 * <li>a separate {@code rowId -&gt; current position} map decouples the
 * indexes from physical positions, so a clustered {@code insertAt} into the
 * middle only shifts positions ({@code O(n)} in the trailing rows) and never
 * re-keys existing rows - the bug pattern fixed by prompt 25; its exact
 * inverse ({@code position -&gt; rowId}, o2 JSONL-2) answers
 * {@link #positionToRowId(int)} in {@code O(1)} so per-row
 * update/delete lookups stay cheap;</li>
 * <li>deletions are tombstones ({@link #deletedRowIds}) with automatic
 * compaction ({@link #compact()} reindexes and reassigns rowIds) when 25% of
 * the live rows are dead.</li>
 * </ul>
 *
 * <p><b>Nested-field indexes (prompt 45):</b> {@link #createIndex(String)}
 * accepts a dot-path and resolves it through the shared path engine
 * {@link JsonPathResolver}. A path that is an exact schema column
 * ({@code flatten} layout stores leaves literally as {@code user.id}) is
 * indexed directly from the row array slot. A dot-path into a whole-JSON
 * {@code json_column} cell resolves to the longest schema-column prefix and
 * the key is extracted per row via {@link JsonPathResolver#extract}; scalars
 * are indexed as their raw token text (mirroring what a JSON Path SELECT
 * returns), so the two modes are each internally consistent with their own
 * read results.
 *
 * <p><b>Sidecar persistence (prompt 53, prompt 30):</b> the index is persisted
 * next to the data as {@code <table>.idx} through the crash-safe
 * {@link AtomicFileWriter} (temp + fsync + atomic rename), so an interrupted
 * sidecar write never corrupts either the data or a previously valid sidecar.
 * The sidecar carries the owning data file's mtime/size stamp plus the ordered
 * schema columns; {@link #syncFromDisk(String, String, List, String)} adopts
 * the persisted maps only when the stamp, the schema and the row count all
 * match, and otherwise rebuilds the index from the freshly loaded rows
 * (re-creating every previously persisted index column).
 *
 * <p><b>Append mode (prompt 49):</b> new rows are assigned fresh rowIds and
 * added to the indexes incrementally via {@link #appendRow(Object[], int)}
 * with no rebuild; deletions are mirrored during the delete so delta-driven
 * reloads stay consistent.
 *
 * <p><b>Deferred bulk updates (prompt 35):</b>
 * {@link #beginBulkUpdate()}/{@link #endBulkUpdate()} open a window in which
 * {@link #insertAt(int, Object[])}/{@link #deleteRow(int)} only mutate the
 * mirror row list and mark the index state dirty; the single rebuild runs at
 * {@link #endBulkUpdate()}, keeping mass delete/insert operations linear
 * instead of quadratic.
 *
 * <p><b>Posting-list invariant (o2 JSONL-4, mirror of o2 CSV-6):</b> every
 * key -&gt; rowId posting collection (secondary and nested) is a
 * {@link LinkedHashSet}: removal is an O(1) hash-lookup (an
 * {@code ArrayList.remove(Object)} scan is O(k) per call and made
 * updateRow/deleteRow O(n^2) in a row loop under low-cardinality keys), and
 * insertion order equals the old append order so translated positions stay
 * ascending. The on-disk sidecar keeps {@code List<Long>} postings (wire
 * compatibility); adoption converts to the set type.
 *
 * <p><b>Thread safety:</b> like the delimited manager, this manager is
 * <i>not</i> internally synchronized. All mutable state is guarded by the
 * owning {@link diesel.Table} {@code tableLock}: mutations under the write
 * lock, lookups under the read or write lock.
 */
public final class JsonlIndexManager {

    private static final Logger LOGGER = LoggerFactory.getLogger(JsonlIndexManager.class);

    private static final Comparator<Object> KEY_ORDER = (a, b) -> {
        if (a != null && b != null && a instanceof Comparable && b instanceof Comparable) {
            try {
                @SuppressWarnings("unchecked")
                Comparable<Object> ca = (Comparable<Object>) a;
                return ca.compareTo(b);
            } catch (ClassCastException ignored) {
                return String.valueOf(a).compareTo(String.valueOf(b));
            }
        }
        return String.valueOf(a).compareTo(String.valueOf(b));
    };

    /** Tombstone compaction threshold: auto-compact when deleted/live exceeds this. */
    private static final double COMPACTION_THRESHOLD = 0.25;

    /** JSONL parallel read config key (prompt 54): min data lines to parallelize. */
    private static final String PARALLEL_READ_THRESHOLD_KEY = "jsonl.parallel.read.threshold";

    private static final long DEFAULT_PARALLEL_READ_THRESHOLD = 10_000L;

    private static final Properties ROOT_CONFIG = loadRootConfig();

    private final String tableName;
    private final JsonParserConfig config;
    private List<String> columns;
    private final SchemaIndex schemaIndex;
    private RowArrays rowColumns;

    /** Mirror of the storage's rows (the very same array objects, prompt 36). */
    private List<Object[]> rows = new ArrayList<>();
    private String primaryKeyColumn;
    private final NavigableMap<Object, Long> primaryKeyIndex = new TreeMap<>(KEY_ORDER);
    /**
     * Literal-column secondary indexes: column name -&gt; key -&gt; rowIds.
     *
     * <p><b>o2 JSONL-4</b> (mirror of o2 CSV-6): the posting collection is a
     * {@link LinkedHashSet}, so {@code removeIndexedRow} disassociates a row
     * in O(1) hash-lookup per index instead of the O(k) linear
     * {@code ArrayList.remove(Object)} scan (k = posting size; under a
     * low-cardinality key k is ~O(n), making updateRow/deleteRow O(n^2) in a
     * row loop). Insertion order equals the old ArrayList-append order, so
     * translated positions stay ascending; read sites accept any
     * {@link Iterable} (see {@link #collectPositions}).
     */
    private final Map<String, NavigableMap<Object, LinkedHashSet<Long>>> secondaryIndexes =
            new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    /** Dot-path secondary indexes over whole-JSON cells (prompt 45). */
    private final Map<String, NestedIndex> nestedIndexes = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);

    private long nextRowId = 0;
    private final NavigableMap<Long, Integer> rowIdToPosition = new TreeMap<>();
    /**
     * Exact inverse of {@link #rowIdToPosition}: physical position -&gt; rowId
     * (o2 JSONL-2, mirror of the delimited manager's map). Keeps
     * {@link #positionToRowId(int)} an O(1) lookup instead of an O(R) scan
     * over the entry set — {@code updateRow}/{@code deleteRow} call it per
     * mutation, so the scan made K updates cost O(K * R).
     *
     * <p><b>Invariant:</b> mutated only alongside {@code rowIdToPosition} at
     * the same five sites (appendRow, insertAt, deleteRow, reindex,
     * adoptSidecar); the insert/delete shift walks move entries in both maps
     * in lockstep (o2 JSONL-3).
     */
    private final Map<Integer, Long> positionToRowIdMap = new HashMap<>();
    private final Set<Long> deletedRowIds = new HashSet<>();

    private boolean bulkMode;
    private boolean bulkDirty;
    private boolean loadedFromSidecar;

    /** Cached byte pre-scan of the JSONL data file (prompt 54), guarded by the
     * owning table's lock like the delimited manager's; volatile copy-on-write
     * so parallel readers observe one consistent snapshot. */
    private volatile JsonlParallelLoader.LineIndexCache lineIndexCache;

    /**
     * @param tableName the table name
     * @param columns   the ordered schema column names
     * @param config    the streaming JSON configuration used for nested
     *                  dot-path key extraction (prompt 45)
     */
    public JsonlIndexManager(String tableName, List<String> columns, JsonParserConfig config) {
        this.tableName = tableName == null ? "" : tableName;
        this.columns = new ArrayList<>(columns == null ? List.of() : columns);
        TreeMap<String, Integer> indexByName = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (int i = 0; i < this.columns.size(); i++) {
            indexByName.put(this.columns.get(i), i);
        }
        this.schemaIndex = new SchemaIndex(this.columns, indexByName);
        this.rowColumns = new RowArrays(this.columns);
        this.config = config != null ? config : JsonParserConfig.defaults();
    }

    /** Returns the table name. */
    public String getTableName() {
        return tableName;
    }

    /** Returns the ordered schema column names this manager is aligned with. */
    public List<String> getColumns() {
        return new ArrayList<>(columns);
    }

    /**
     * Re-aligns the manager with a new schema (column list/layout). Used after
     * a JSONL load that adopted or expanded the schema (prompt 44 hybrid /
     * inferred modes). The caller immediately re-syncs the index afterwards
     * ({@link #syncFromDisk} or {@link #markDirty}), which rebuilds or adopts
     * all structures against the new layout.
     */
    public void adoptSchema(List<String> newColumns) {
        this.columns = new ArrayList<>(newColumns == null ? List.of() : newColumns);
        this.rowColumns = new RowArrays(this.columns);
    }

    /** Returns the configured primary-key column, or {@code null}. */
    public String getPrimaryKeyColumn() {
        return primaryKeyColumn;
    }

    /** Sets (or clears) the primary-key column and rebuilds the indexes. */
    public void setPrimaryKeyColumn(String primaryKeyColumn) {
        this.primaryKeyColumn = resolveColumn(primaryKeyColumn);
        reindex();
    }

    /**
     * Wholesale row replacement: adopts the storage's current rows (sharing the
     * array objects) and rebuilds the index. Outside a bulk-update window this
     * is a full immediate rebuild; inside one the new rows are snapped into the
     * mirror list and the rebuild is deferred to {@link #endBulkUpdate()}.
     *
     * @param data             the rows to index, or {@code null} for an empty table
     * @param primaryKeyColumn the primary-key column, or {@code null} for none
     */
    public void markDirty(List<Object[]> data, String primaryKeyColumn) {
        if (!bulkMode) {
            this.rows = data != null ? new ArrayList<>(data) : new ArrayList<>();
            this.primaryKeyColumn = resolveColumn(primaryKeyColumn);
            secondaryIndexes.clear();
            nestedIndexes.clear();
            loadedFromSidecar = false;
            reindex();
            return;
        }
        this.rows = data != null ? new ArrayList<>(data) : new ArrayList<>();
        this.primaryKeyColumn = resolveColumn(primaryKeyColumn);
        bulkDirty = true;
    }

    // ─── Stable row-id: append / insertAt / update / delete ─────────────

    /**
     * Appends a row (at the end of the storage). Assigns a fresh stable rowId
     * and adds it to all maintained indexes incrementally - no rebuild, so
     * JSONL append-mode saves never reconstruct the index.
     */
    public void appendRow(Object[] row, int rowIndex) {
        long rid = nextRowId++;
        rowIdToPosition.put(rid, rowIndex);
        positionToRowIdMap.put(rowIndex, rid); // o2 JSONL-2
        rows.add(rowIndex, row);
        insertIndexedRow(row, rid);
    }

    /**
     * Inserts a row at the given physical position, shifting all later
     * positions up by one. The new row gets a fresh stable rowId; existing
     * key -&gt; rowId mappings are untouched (only the position map shifts), so
     * insertion cost is proportional to the rows after the insertion point and
     * never re-keys the whole table. Inside a bulk-update window the row is
     * only added to the mirror list and everything is deferred to the closing
     * {@link #endBulkUpdate()} rebuild.
     */
    public void insertAt(int rowIndex, Object[] row) {
        if (bulkMode) {
            rows.add(rowIndex, row);
            bulkDirty = true;
            return;
        }
        long rid = nextRowId++;
        rowIdToPosition.put(rid, rowIndex);
        rows.add(rowIndex, row);
        // o2 JSONL-2/3: shift via the inverse map instead of the O(R)
        // entry-set walk. Same O(R) worst case, but cache-friendlier
        // (contiguous Integer keys, no boxing of setValue) and it keeps
        // positionToRowIdMap in sync as a side effect. Walk downward so each
        // move p -> p+1 lands in a slot vacated by the prior iteration. The
        // fresh rid is not in the inverse map yet, so the walk cannot touch
        // it — its position entry goes in after the shift.
        for (int p = rows.size() - 2; p >= rowIndex; p--) {
            Long rid2 = positionToRowIdMap.remove(p);
            if (rid2 != null) {
                positionToRowIdMap.put(p + 1, rid2);
                rowIdToPosition.put(rid2, p + 1);
            }
        }
        positionToRowIdMap.put(rowIndex, rid); // o2 JSONL-2
        insertIndexedRow(row, rid);
    }

    /**
     * Replaces the row at {@code rowIndex}, refreshing both its key -&gt; rowId
     * index entries and keeping the same stable rowId.
     */
    public void updateRow(Object[] oldRow, int rowIndex, Object[] newRow) {
        Long rid = positionToRowId(rowIndex);
        if (rid == null) {
            return;
        }
        removeIndexedRow(oldRow, rid);
        insertIndexedRow(newRow, rid);
    }

    /**
     * Marks the row at the given physical position as deleted (tombstone),
     * shifts all later positions down by one and auto-compacts when the dead
     * ratio exceeds {@link #COMPACTION_THRESHOLD}. Inside a bulk-update window
     * the row is only removed from the mirror list and the rebuild is deferred.
     */
    public void deleteRow(int rowIndex) {
        if (bulkMode) {
            if (rowIndex < 0 || rowIndex >= rows.size()) {
                return;
            }
            rows.remove(rowIndex);
            bulkDirty = true;
            return;
        }
        Long rid = positionToRowId(rowIndex);
        if (rid == null) {
            return;
        }
        Object[] row = rows.remove(rowIndex);
        removeIndexedRow(row, rid);
        rowIdToPosition.remove(rid);
        positionToRowIdMap.remove(rowIndex); // o2 JSONL-2
        deletedRowIds.add(rid);
        // o2 JSONL-2/3: shift via the inverse map (mirror of insertAt).
        for (int p = rowIndex; p < rows.size(); p++) {
            Long rid2 = positionToRowIdMap.remove(p + 1);
            if (rid2 != null) {
                positionToRowIdMap.put(p, rid2);
                rowIdToPosition.put(rid2, p);
            }
        }
        int liveRows = rowIdToPosition.size();
        if (liveRows > 0 && (double) deletedRowIds.size() / liveRows > COMPACTION_THRESHOLD) {
            compact();
        }
    }

    /**
     * Full rebuild: clears all tombstones, reassigns rowIds sequentially and
     * rebuilds every index from scratch.
     */
    public void compact() {
        reindex();
    }

    /** Rebuilds the primary, secondary and nested indexes from the mirror rows. */
    public void reindex() {
        primaryKeyIndex.clear();
        for (NavigableMap<Object, LinkedHashSet<Long>> index : secondaryIndexes.values()) {
            index.clear();
        }
        for (NestedIndex nested : nestedIndexes.values()) {
            nested.tree.clear();
        }
        rowIdToPosition.clear();
        positionToRowIdMap.clear(); // o2 JSONL-2
        deletedRowIds.clear();
        nextRowId = 0;
        for (int i = 0; i < rows.size(); i++) {
            long rid = nextRowId++;
            rowIdToPosition.put(rid, i);
            positionToRowIdMap.put(i, rid); // o2 JSONL-2
            insertIndexedRow(rows.get(i), rid);
        }
    }

    // ─── Deferred bulk updates (prompt 35) ─────────────────────────────

    /** Enters a deferred bulk-update window (see class javadoc). */
    public void beginBulkUpdate() {
        bulkMode = true;
    }

    /**
     * Leaves a deferred bulk-update window and performs the single index
     * rebuild accumulated while dirty. Must be paired with
     * {@link #beginBulkUpdate()}, even on exceptional paths.
     */
    public void endBulkUpdate() {
        bulkMode = false;
        if (bulkDirty) {
            bulkDirty = false;
            reindex();
        }
    }

    /** Returns whether a deferred bulk-update window is open. */
    public boolean isBulkUpdating() {
        return bulkMode;
    }

    // ─── Index construction ─────────────────────────────────────────────

    /**
     * Creates (or returns) an index over the given column name or dot-path.
     * A plain schema column (or a literal dot-named flatten leaf such as
     * {@code user.id}) is indexed from the row array slot; a dot-path into a
     * whole-JSON {@code json_column} cell is indexed by the per-row extracted
     * value (prompt 45). Returns {@code false} when the path resolves to no
     * schema column.
     */
    public boolean createIndex(String columnOrPath) {
        if (columnOrPath == null || columnOrPath.isBlank()) {
            return false;
        }
        JsonPathResolver.ResolvedPath resolved = schemaIndex.resolve(columnOrPath);
        if (resolved.columnIndex() < 0) {
            return false;
        }
        if (resolved.isPlain()) {
            return createPlainIndex(resolved.column());
        }
        if (nestedIndexes.containsKey(columnOrPath)) {
            return true;
        }
        NavigableMap<Object, LinkedHashSet<Long>> tree = buildNestedTree(resolved);
        nestedIndexes.put(columnOrPath, new NestedIndex(resolved, tree));
        return true;
    }

    private boolean createPlainIndex(String column) {
        if (primaryKeyColumn != null && primaryKeyColumn.equalsIgnoreCase(column)
                || secondaryIndexes.containsKey(column)) {
            return true;
        }
        NavigableMap<Object, LinkedHashSet<Long>> index = new TreeMap<>(KEY_ORDER);
        for (Map.Entry<Long, Integer> e : rowIdToPosition.entrySet()) {
            Object key = rowColumns.get(rows.get(e.getValue()), column);
            if (key != null) {
                index.computeIfAbsent(key, k -> new LinkedHashSet<>()).add(e.getKey());
            }
        }
        secondaryIndexes.put(column, index);
        return true;
    }

    private NavigableMap<Object, LinkedHashSet<Long>> buildNestedTree(JsonPathResolver.ResolvedPath resolved) {
        NavigableMap<Object, LinkedHashSet<Long>> tree = new TreeMap<>(KEY_ORDER);
        for (Map.Entry<Long, Integer> e : rowIdToPosition.entrySet()) {
            Object key = nestedKey(resolved, rows.get(e.getValue()));
            if (key != null) {
                tree.computeIfAbsent(key, k -> new LinkedHashSet<>()).add(e.getKey());
            }
        }
        return tree;
    }

    /** Returns the column names / dot-paths that have a maintained index. */
    public List<String> getIndexColumns() {
        List<String> result = new ArrayList<>();
        if (primaryKeyColumn != null) {
            result.add(primaryKeyColumn);
        }
        result.addAll(secondaryIndexes.keySet());
        result.addAll(nestedIndexes.keySet());
        return result;
    }

    // ─── Index queries ───────────────────────────────────────────────────

    /**
     * Exact primary-key search, {@code O(log n)}.
     *
     * @param key the primary-key value
     * @return the matching row indices, or an empty list when absent
     */
    public List<Integer> searchByPrimaryKey(Object key) {
        if (key == null || primaryKeyColumn == null || primaryKeyIndex.isEmpty()) {
            return List.of();
        }
        Long rowId = primaryKeyIndex.get(key);
        if (rowId == null) {
            return List.of();
        }
        Integer pos = rowIdToPosition.get(rowId);
        return pos == null ? List.of() : List.of(pos);
    }

    /**
     * Exact equality search over the primary-key, a literal secondary index or
     * a nested dot-path index.
     *
     * @param column the column or dot-path to search (case-insensitive)
     * @param key    the value to look up
     * @return the matching row indices, possibly empty
     */
    public List<Integer> search(String column, Object key) {
        if (column == null || key == null) {
            return List.of();
        }
        if (primaryKeyColumn != null && primaryKeyColumn.equalsIgnoreCase(column)) {
            return searchByPrimaryKey(key);
        }
        NavigableMap<Object, LinkedHashSet<Long>> index = secondaryIndexes.get(column);
        if (index == null) {
            NestedIndex nested = nestedIndexes.get(column);
            if (nested != null) {
                index = nested.tree;
            }
        }
        if (index == null) {
            return List.of();
        }
        Collection<Long> ids = index.get(key);
        return ids == null ? List.of() : translateRowIdsToPositions(ids);
    }

    /**
     * Inclusive range search over the primary-key, a literal secondary index or
     * a nested dot-path index.
     *
     * @param column the column or dot-path to search (case-insensitive)
     * @param low    the inclusive lower bound, or {@code null} for open-ended
     * @param high   the inclusive upper bound, or {@code null} for open-ended
     * @return the matching row indices, possibly empty
     */
    public List<Integer> rangeSearch(String column, Object low, Object high) {
        if (column == null) {
            return List.of();
        }
        if (primaryKeyColumn != null && primaryKeyColumn.equalsIgnoreCase(column)) {
            return collectPositions(subRange(primaryKeyIndex, low, high));
        }
        NavigableMap<Object, LinkedHashSet<Long>> index = secondaryIndexes.get(column);
        if (index == null) {
            NestedIndex nested = nestedIndexes.get(column);
            if (nested != null) {
                index = nested.tree;
            }
        }
        if (index == null) {
            return List.of();
        }
        return collectPositions(subRange(index, low, high));
    }

    // ─── Sidecar persistence (prompt 53) ────────────────────────────────

    /**
     * Persists the index to {@code <table>.idx} next to the data file, stamped
     * with the data file's identity, mtime and size plus the current schema
     * columns. The sidecar is written atomically via {@link AtomicFileWriter}
     * (prompt 30), so a crash mid-write leaves the previous valid sidecar (or
     * no sidecar) behind and can never corrupt the data file. Writes are
     * skipped when nothing is indexed (no primary key, no secondary/nested
     * columns). A failed write is logged and never fails the caller's save.
     */
    public void persist(String idxFile, String dataPath) throws IOException {
        if (primaryKeyColumn == null && secondaryIndexes.isEmpty() && nestedIndexes.isEmpty()) {
            return;
        }
        File dataFile = new File(dataPath);
        IndexSidecar sidecar = snapshot(dataFile);
        try (AtomicFileWriter afw = AtomicFileWriter.openBinary(new File(idxFile))) {
            ObjectOutputStream oos = new ObjectOutputStream(afw.outputStream());
            oos.writeObject(sidecar);
            oos.flush();
            afw.commit();
        }
        LOGGER.info("JsonlIndexManager {} persisted {} index entries to {}", tableName,
                sidecar.getRowIdToPosition().size(), idxFile);
    }

    /**
     * Re-synchronises the index state against the loaded rows and the persisted
     * sidecar:
     * <ul>
     * <li>when the sidecar exists and its stamp (data mtime/size), schema
     * columns and row count all match the freshly loaded state, the persisted
     * maps are adopted directly -- no rebuild, which is the reload fast path;</li>
     * <li>otherwise the index is rebuilt from the loaded rows and every
     * previously persisted index column is re-created (prompt 53
     * "rebuild upon mismatch").</li>
     * </ul>
     * A corrupt/truncated sidecar is logged and treated as a miss (the load
     * of the data itself never fails because of a bad sidecar).
     *
     * @param idxFile     the {@code <table>.idx} sidecar path
     * @param dataPath    the physical data file ({@code .jsonl} or compressed variant)
     * @param currentRows the freshly loaded storage rows (their arrays are adopted)
     * @param primaryKeyColumn the table's primary-key column, or {@code null}
     * @return {@code true} when the persisted sidecar was adopted without a rebuild
     */
    public boolean syncFromDisk(String idxFile, String dataPath, List<Object[]> currentRows, String primaryKeyColumn) {
        this.rows = currentRows != null ? new ArrayList<>(currentRows) : new ArrayList<>();
        this.primaryKeyColumn = resolveColumn(primaryKeyColumn);
        loadedFromSidecar = false;
        IndexSidecar sidecar = readSidecar(new File(idxFile));
        File dataFile = new File(dataPath);
        if (sidecar != null && dataFile.exists()
                && sidecar.getDataMtime() == dataFile.lastModified()
                && sidecar.getDataSize() == dataFile.length()
                && columnsMatch(sidecar.getColumns(), columns)
                && (sidecar.getRowIdToPosition() == null
                    || sidecar.getRowIdToPosition().size() == rows.size())) {
            adoptSidecar(sidecar);
            loadedFromSidecar = true;
            LOGGER.info("JsonlIndexManager {} loaded {} index entries from sidecar {}", tableName,
                    rowIdToPosition.size(), idxFile);
            return true;
        }
        secondaryIndexes.clear();
        nestedIndexes.clear();
        reindex();
        if (sidecar != null) {
            for (String column : sidecar.getIndexedColumns()) {
                createIndex(column);
            }
        }
        LOGGER.info("JsonlIndexManager {} rebuilt index for {} rows ({})", tableName, rows.size(),
                sidecar == null ? "no sidecar" : "stale/invalid sidecar");
        return false;
    }

    /** Returns whether the last {@link #syncFromDisk} adopted a fresh sidecar. */
    public boolean isLoadedFromSidecar() {
        return loadedFromSidecar;
    }

    /** Returns the current live row count mirrored by the index. */
    public int getRowCount() {
        return rowIdToPosition.size();
    }

    /** Returns the number of tombstoned (deleted) rowIds pending compaction. */
    public int getDeletedCount() {
        return deletedRowIds.size();
    }

    /** Returns the next rowId that will be assigned. */
    public long getNextRowId() {
        return nextRowId;
    }

    // ─── Parallel read (prompt 54) ───────────────────────────────────

    /**
     * Reads a JSONL data file through the byte-offset parallel loader
     * ({@link JsonlParallelLoader}) when beneficial, or returns {@code null}
     * so the caller falls back to its sequential path.
     * <ul>
     * <li>only plain (uncompressed) files are parallelized - compressed JSONL
     * is frame-based and not byte-addressable (see
     * {@link JsonlParallelLoader}); the caller never passes those here;</li>
     * <li>the file is pre-scanned once (one byte pass) and the result is cached
     * until the file's mtime/size changes (prompt 34 contract);</li>
     * <li>below {@code jsonl.parallel.read.threshold} data lines or above
     * {@link Integer#MAX_VALUE} the method returns {@code null} (sequential is
     * cheaper);</li>
     * <li>a missing/empty file also returns {@code null}.</li>
     * </ul>
     *
     * @param file        the plain {@code .jsonl} data file
     * @param columns     the ordered schema column names to read against
     * @param columnTypes column name to expected Java type
     * @param config      the streaming JSON configuration
     * @return the loaded rows and presence flags in file order, or
     *         {@code null} when the parallel path was not taken
     * @throws IOException on I/O errors
     */
    public JsonlParallelLoader.JsonlLoadResult loadFromFileParallelArrays(
            File file, List<String> columns, Map<String, Class<?>> columnTypes,
            JsonParserConfig config) throws IOException {
        if (file == null || !file.exists() || !file.isFile()) {
            return null;
        }
        JsonlParallelLoader.LineIndex index = preScan(file);
        long totalDataLines = index.dataLineCount();
        if (totalDataLines == 0 || totalDataLines < parallelReadThreshold()
                || totalDataLines > Integer.MAX_VALUE) {
            return null;
        }
        return JsonlParallelLoader.loadParallel(file, index, columns, columnTypes, config,
                StorageConfig.getCharset());
    }

    /**
     * Returns the cached pre-scan for the file, re-scanning only on mtime/size
     * change. Package-visible so {@link JsonlBlockManager} (prompt 55) shares
     * the same byte-offset scan instead of running a second full-file pass.
     */
    JsonlParallelLoader.LineIndex preScan(File file) throws IOException {
        JsonlParallelLoader.LineIndexCache cached = lineIndexCache;
        if (cached != null && cached.matches(file)) {
            return cached.index;
        }
        JsonlParallelLoader.LineIndex index = JsonlParallelLoader.preScan(file, StorageConfig.getCharset());
        try {
            lineIndexCache = new JsonlParallelLoader.LineIndexCache(
                    file.getAbsolutePath(), file.lastModified(), file.length(), index);
        } catch (SecurityException ignored) {
            LOGGER.trace("Security exception when caching line index, proceeding without cache", ignored);
        }
        return index;
    }

    /**
     * Like {@link #preScan(File)}, but retains the whole-file byte buffer on
     * the returned {@link JsonlParallelLoader.LineIndex} so callers can iterate
     * lines from the buffer without re-reading the file from disk. The cached
     * result is shared with {@link #preScan(File)}, so a later call to either
     * method (on the same file) will return the same index.
     */
    JsonlParallelLoader.LineIndex preScanKeepBytes(File file) throws IOException {
        JsonlParallelLoader.LineIndexCache cached = lineIndexCache;
        if (cached != null && cached.matches(file)) {
            return cached.index;
        }
        JsonlParallelLoader.LineIndex index = JsonlParallelLoader.preScanKeepBytes(file, StorageConfig.getCharset());
        try {
            lineIndexCache = new JsonlParallelLoader.LineIndexCache(
                    file.getAbsolutePath(), file.lastModified(), file.length(), index);
        } catch (SecurityException ignored) {
            LOGGER.trace("Security exception when caching line index, proceeding without cache", ignored);
        }
        return index;
    }

    /**
     * Drops the cached byte-offset pre-scan so the next {@link #preScan(File)}
     * re-scans the file. Explicit discarding is only needed after an append or
     * compaction rewrite inside the same storage session (the stamp would also
     * self-heal on the next mtime/size mismatch).
     */
    public void invalidateLineIndexCache() {
        lineIndexCache = null;
    }

    /** Resolves {@code jsonl.parallel.read.threshold}: sysprop > config.properties > default. */
    private long parallelReadThreshold() {
        String override = System.getProperty(PARALLEL_READ_THRESHOLD_KEY);
        if (override != null) {
            try {
                return Long.parseLong(override.trim());
            } catch (NumberFormatException ignored) {
                LOGGER.debug("Invalid long value for override: " + override + ", trying config", ignored);
            }
        }
        String configured = ROOT_CONFIG.getProperty(PARALLEL_READ_THRESHOLD_KEY);
        if (configured != null) {
            try {
                return Long.parseLong(configured.trim());
            } catch (NumberFormatException ignored) {
                LOGGER.debug("Invalid long value for configured setting: " + configured + ", using default", ignored);
            }
        }
        return DEFAULT_PARALLEL_READ_THRESHOLD;
    }

    private static Properties loadRootConfig() {
        Properties props = new Properties();
        try {
            File configFile = new File(ErrorMessages.CONFIG_FILE);
            if (configFile.exists()) {
                try (FileInputStream fis = new FileInputStream(configFile)) {
                    props.load(fis);
                }
            }
        } catch (Exception ignored) {
            LOGGER.debug("Config error for JsonlIndexManager, using defaults: {}", ignored.getMessage());
        }
        return props;
    }

    // ─── Internal helpers ───────────────────────────────────────────────

    /** Injects a new row into all maintained indexes under the given rowId. */
    private void insertIndexedRow(Object[] row, long rid) {
        if (primaryKeyColumn != null) {
            Object key = rowColumns.get(row, primaryKeyColumn);
            if (key != null) {
                primaryKeyIndex.put(key, rid);
            }
        }
        for (Map.Entry<String, NavigableMap<Object, LinkedHashSet<Long>>> entry : secondaryIndexes.entrySet()) {
            Object key = rowColumns.get(row, entry.getKey());
            if (key != null) {
                entry.getValue().computeIfAbsent(key, k -> new LinkedHashSet<>()).add(rid);
            }
        }
        for (NestedIndex nested : nestedIndexes.values()) {
            Object key = nestedKey(nested.path, row);
            if (key != null) {
                nested.tree.computeIfAbsent(key, k -> new LinkedHashSet<>()).add(rid);
            }
        }
    }

    /** Removes a row from all maintained indexes. */
    private void removeIndexedRow(Object[] row, long rid) {
        if (primaryKeyColumn != null) {
            Object key = rowColumns.get(row, primaryKeyColumn);
            if (key != null && rid == primaryKeyIndex.getOrDefault(key, -1L)) {
                primaryKeyIndex.remove(key);
            }
        }
        for (Map.Entry<String, NavigableMap<Object, LinkedHashSet<Long>>> entry : secondaryIndexes.entrySet()) {
            removePosting(entry.getValue(), rowColumns.get(row, entry.getKey()), rid);
        }
        for (NestedIndex nested : nestedIndexes.values()) {
            removePosting(nested.tree, nestedKey(nested.path, row), rid);
        }
    }

    private static void removePosting(NavigableMap<Object, LinkedHashSet<Long>> tree, Object key, long rid) {
        if (key == null) {
            return;
        }
        LinkedHashSet<Long> ids = tree.get(key);
        if (ids != null) {
            ids.remove(rid); // o2 JSONL-4: O(1) hash-lookup, was O(k) ArrayList scan
            if (ids.isEmpty()) {
                tree.remove(key);
            }
        }
    }

    /** Extracts a nested dot-path key from a whole-JSON cell (prompt 45). */
    private Object nestedKey(JsonPathResolver.ResolvedPath path, Object[] row) {
        Object holder = rowColumns.get(row, path.column());
        if (holder == null) {
            return null;
        }
        return JsonPathResolver.extract(String.valueOf(holder), path.segments(), config);
    }

    /** Returns the rowId at the given physical position, or {@code null}. */
    private Long positionToRowId(int position) {
        // o2 JSONL-2: O(1) inverse-map lookup instead of the O(R) entry scan.
        return positionToRowIdMap.get(position);
    }

    /** Translates rowIds into current physical positions, sorted ascending. */
    private List<Integer> translateRowIdsToPositions(Collection<Long> rowIds) {
        List<Integer> result = new ArrayList<>(rowIds.size());
        for (Long rid : rowIds) {
            Integer pos = rowIdToPosition.get(rid);
            if (pos != null) {
                result.add(pos);
            }
        }
        result.sort(Integer::compareTo);
        return result;
    }

    private static Map<Object, ?> subRange(NavigableMap<Object, ?> map, Object low, Object high) {
        if (map.isEmpty()) {
            return map;
        }
        if (low != null && high != null) {
            if (KEY_ORDER.compare(low, high) > 0) {
                return new TreeMap<>(KEY_ORDER);
            }
            return map.subMap(low, true, high, true);
        }
        if (low != null) {
            return map.tailMap(low, true);
        }
        if (high != null) {
            return map.headMap(high, true);
        }
        return map;
    }

    private List<Integer> collectPositions(Map<Object, ?> entries) {
        if (entries.isEmpty()) {
            return List.of();
        }
        List<Long> rowIds = new ArrayList<>();
        for (Object value : entries.values()) {
            if (value instanceof Long rid) {
                rowIds.add(rid);
            } else if (value instanceof Iterable<?> ids) { // o2 JSONL-4: posting lists are LinkedHashSet now — a List check would silently drop them
                for (Object id : ids) {
                    if (id instanceof Long rid) {
                        rowIds.add(rid);
                    }
                }
            }
        }
        return translateRowIdsToPositions(rowIds);
    }

    private String resolveColumn(String column) {
        if (column == null) {
            return null;
        }
        for (String c : columns) {
            if (c.equalsIgnoreCase(column)) {
                return c;
            }
        }
        return column;
    }

    private static boolean columnsMatch(List<String> expected, List<String> actual) {
        if (expected == null) {
            return true;
        }
        if (actual == null || expected.size() != actual.size()) {
            return false;
        }
        for (int i = 0; i < expected.size(); i++) {
            if (!expected.get(i).equalsIgnoreCase(actual.get(i))) {
                return false;
            }
        }
        return true;
    }

    // ─── Sidecar serialization ──────────────────────────────────────────

    private IndexSidecar snapshot(File dataFile) {
        Map<Object, Long> primaryIterable = null;
        if (primaryKeyColumn != null && !primaryKeyIndex.isEmpty()) {
            primaryIterable = new LinkedHashMap<>(primaryKeyIndex);
        }
        Map<String, Map<Object, List<Long>>> secondaryMaps = new LinkedHashMap<>();
        for (Map.Entry<String, NavigableMap<Object, LinkedHashSet<Long>>> e : secondaryIndexes.entrySet()) {
            Map<Object, List<Long>> copy = new LinkedHashMap<>();
            for (Map.Entry<Object, LinkedHashSet<Long>> k : e.getValue().entrySet()) {
                // Sidecar wire format stays List<Long> (o2 JSONL-4): Java-serialised
                // .idx files written before the LinkedHashSet switch stay readable.
                copy.put(k.getKey(), new ArrayList<>(k.getValue()));
            }
            secondaryMaps.put(e.getKey(), copy);
        }
        Map<String, Map<Object, List<Long>>> nestedMaps = new LinkedHashMap<>();
        for (Map.Entry<String, NestedIndex> e : nestedIndexes.entrySet()) {
            Map<Object, List<Long>> copy = new LinkedHashMap<>();
            for (Map.Entry<Object, LinkedHashSet<Long>> k : e.getValue().tree.entrySet()) {
                copy.put(k.getKey(), new ArrayList<>(k.getValue()));
            }
            nestedMaps.put(e.getKey(), copy);
        }
        List<String> indexedColumns = new ArrayList<>();
        indexedColumns.addAll(secondaryIndexes.keySet());
        indexedColumns.addAll(nestedIndexes.keySet());
        return new IndexSidecar(new IndexSidecar.Spec(IndexSidecar.FORMAT_VERSION,
                dataFile.getAbsolutePath(), dataFile.lastModified(), dataFile.length(),
                new ArrayList<>(columns), primaryKeyColumn, indexedColumns, primaryIterable,
                secondaryMaps, nestedMaps, new LinkedHashMap<>(rowIdToPosition), nextRowId));
    }

    private IndexSidecar readSidecar(File idxFile) {
        if (!idxFile.exists()) {
            return null;
        }
        AtomicFileWriter.warnInterruptedWrite(idxFile.toPath());
        try (FileInputStream fis = new FileInputStream(idxFile);
             ObjectInputStream ois = new ObjectInputStream(fis)) {
            Object obj = ois.readObject();
            if (obj instanceof IndexSidecar sidecar && sidecar.getFormatVersion() <= IndexSidecar.FORMAT_VERSION) {
                return sidecar;
            }
            return null;
        } catch (IOException | ClassNotFoundException e) {
            LOGGER.warn("JsonlIndexManager {} failed to read index sidecar {}: {}", tableName, idxFile.getPath(),
                    e.getMessage());
            return null;
        }
    }

    /** Replaces the manager state with the maps persisted in a fresh sidecar. */
    private void adoptSidecar(IndexSidecar sidecar) {
        primaryKeyIndex.clear();
        secondaryIndexes.clear();
        nestedIndexes.clear();
        deletedRowIds.clear();
        if (sidecar.getPrimaryKeyRowIds() != null) {
            primaryKeyIndex.putAll(sidecar.getPrimaryKeyRowIds());
        }
        if (sidecar.getSecondaryRowIds() != null) {
            adoptPostings(sidecar.getSecondaryRowIds(), secondaryIndexes);
        }
        if (sidecar.getNestedRowIds() != null) {
            adoptNestedPostings(sidecar.getNestedRowIds());
        }
        rowIdToPosition.clear();
        rowIdToPosition.putAll(sidecar.getRowIdToPosition());
        // o2 JSONL-2: rebuild the exact inverse of the adopted map.
        positionToRowIdMap.clear();
        for (Map.Entry<Long, Integer> e : rowIdToPosition.entrySet()) {
            positionToRowIdMap.put(e.getValue(), e.getKey());
        }
        nextRowId = Math.max(sidecar.getNextRowId(),
                (rowIdToPosition.isEmpty() ? 0L : rowIdToPosition.lastKey()) + 1);
    }

    private void adoptPostings(Map<String, ? extends Map<?, ? extends List<Long>>> source,
                               Map<String, NavigableMap<Object, LinkedHashSet<Long>>> target) {
        for (Map.Entry<String, ? extends Map<?, ? extends List<Long>>> e : source.entrySet()) {
            target.put(e.getKey(), convertPostings(e.getValue()));
        }
    }

    private void adoptNestedPostings(Map<String, ? extends Map<?, ? extends List<Long>>> source) {
        for (Map.Entry<String, ? extends Map<?, ? extends List<Long>>> e : source.entrySet()) {
            JsonPathResolver.ResolvedPath path = schemaIndex.resolve(e.getKey());
            if (path.columnIndex() >= 0) {
                nestedIndexes.put(e.getKey(), new NestedIndex(path, convertPostings(e.getValue())));
            }
        }
    }

    private static NavigableMap<Object, LinkedHashSet<Long>> convertPostings(Map<?, ? extends List<Long>> source) {
        NavigableMap<Object, LinkedHashSet<Long>> tree = new TreeMap<>(KEY_ORDER);
        for (Map.Entry<?, ? extends List<Long>> k : source.entrySet()) {
            tree.put(k.getKey(), new LinkedHashSet<>(k.getValue()));
        }
        return tree;
    }

    /** A nested dot-path index bound to its resolved schema path. */
    private static final class NestedIndex {
        final JsonPathResolver.ResolvedPath path;
        final NavigableMap<Object, LinkedHashSet<Long>> tree;

        NestedIndex(JsonPathResolver.ResolvedPath path, NavigableMap<Object, LinkedHashSet<Long>> tree) {
            this.path = path;
            this.tree = tree;
        }
    }

    /**
     * A serialisable snapshot of the index state plus the stamp used to detect
     * stale sidecars. Plain {@link LinkedHashMap}s are used inside instead of
     * comparator-aware {@link TreeMap}s so the snapshot survives Java
     * serialisation without a serializable comparator; the comparator-backed
     * trees are rebuilt on adoption.
     */
    static final class IndexSidecar implements Serializable {
        private static final long serialVersionUID = 1L;
        private static final int FORMAT_VERSION = 1;

        private final int formatVersion;
        private final String dataPath;
        private final long dataMtime;
        private final long dataSize;
        private final List<String> columns;
        private final String primaryKeyColumn;
        private final List<String> indexedColumns;
        private final Map<Serializable, Long> primaryKeyRowIds;
        private final Map<String, Map<Serializable, List<Long>>> secondaryRowIds;
        private final Map<String, Map<Serializable, List<Long>>> nestedRowIds;
        private final Map<Long, Integer> rowIdToPosition;
        private final long nextRowId;

        private record Spec(int formatVersion, String dataPath, long dataMtime, long dataSize,
                            List<String> columns, String primaryKeyColumn, List<String> indexedColumns,
                            Map<Object, Long> primaryKeyRowIds,
                            Map<String, Map<Object, List<Long>>> secondaryRowIds,
                            Map<String, Map<Object, List<Long>>> nestedRowIds,
                            Map<Long, Integer> rowIdToPosition, long nextRowId) {
        }

        IndexSidecar(Spec spec) {
            this.formatVersion = spec.formatVersion();
            this.dataPath = spec.dataPath();
            this.dataMtime = spec.dataMtime();
            this.dataSize = spec.dataSize();
            this.columns = spec.columns();
            this.primaryKeyColumn = spec.primaryKeyColumn();
            this.indexedColumns = spec.indexedColumns();
            this.primaryKeyRowIds = serializableKeys(spec.primaryKeyRowIds());
            this.secondaryRowIds = serializablePostings(spec.secondaryRowIds());
            this.nestedRowIds = serializablePostings(spec.nestedRowIds());
            this.rowIdToPosition = spec.rowIdToPosition();
            this.nextRowId = spec.nextRowId();
        }

        @SuppressWarnings("unchecked")
        private static Map<Serializable, Long> serializableKeys(Map<Object, Long> source) {
            return source == null ? null : (Map<Serializable, Long>) (Map<?, ?>) source;
        }

        @SuppressWarnings("unchecked")
        private static Map<String, Map<Serializable, List<Long>>> serializablePostings(
                Map<String, Map<Object, List<Long>>> source) {
            return source == null ? null : (Map<String, Map<Serializable, List<Long>>>) (Map<?, ?>) source;
        }

        int getFormatVersion() { return formatVersion; }
        String getDataPath() { return dataPath; }
        long getDataMtime() { return dataMtime; }
        long getDataSize() { return dataSize; }
        List<String> getColumns() { return columns; }
        String getPrimaryKeyColumn() { return primaryKeyColumn; }
        List<String> getIndexedColumns() { return indexedColumns; }
        Map<Serializable, Long> getPrimaryKeyRowIds() { return primaryKeyRowIds; }
        Map<String, Map<Serializable, List<Long>>> getSecondaryRowIds() { return secondaryRowIds; }
        Map<String, Map<Serializable, List<Long>>> getNestedRowIds() { return nestedRowIds; }
        Map<Long, Integer> getRowIdToPosition() { return rowIdToPosition; }
        long getNextRowId() { return nextRowId; }
    }
}