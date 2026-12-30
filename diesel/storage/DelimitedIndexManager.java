package diesel.storage;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinWorkerThread;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import diesel.ErrorMessages;

/**
 * Format-agnostic index management for delimited storage backends. Maintains
 * a sorted primary-key index and optional per-column secondary indexes, can
 * read delimited files concurrently using a dedicated daemon
 * {@link ForkJoinPool}, and exposes (deprecated) block helpers that return
 * on-demand slices of the in-memory rows.
 *
 * <p>The row format (CSV, TSV, or any future delimited reader) is supplied via
 * a {@link RowReaderFactory}; configuration keys are namespaced by
 * {@code configPrefix}. Adding a new storage type only requires a reader that
 * implements {@link DelimitedRowReader} plus a factory reference.
 *
 * <p>Indexes are order-preserving red-black trees ({@link TreeMap}), so
 * primary-key lookups and range searches run in {@code O(log n)}. All index
 * structures are self-contained within the storage package and do not depend
 * on the engine's package-private B-tree classes.
 *
 * <p><b>Thread safety:</b> this manager is <i>not</i> internally synchronized.
 * All mutable state (the adopted {@link #rows} buffer visible to subclasses,
 * the primary-key tree, the per-column secondary index trees, the
 * rowId-to-position map, the set of deleted row ids, the row-id counter, and
 * the bulk-mode window flags) is guarded by the owning table's
 * {@link diesel.Table} {@code tableLock}:
 * <ul>
 *   <li>mutations ({@link #buildIndexes(List, String)}, row insert/update/delete
 *       helpers, {@link #endBulkUpdate()}, index rebuilds) must run under the
 *       table <em>write</em> lock;</li>
 *   <li>lookups and read-only helpers may run under the table <em>read</em>
 *       lock (or the write lock).</li>
 * </ul>
 * The concurrent file-read pool touches only thread-confined buffers while the
 * caller holds the lock, and never races the in-memory index structures. The
 * single thread-safe exception is {@link #lineIndexCache}, which is volatile
 * and copy-on-write, so parallel readers observe a consistent snapshot.
 */
public abstract class DelimitedIndexManager {

    private static final Logger LOGGER = LoggerFactory.getLogger(DelimitedIndexManager.class);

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

    /**
     * Shared daemon pool used for parallel file reads and parallel block loads.
     * Daemon threads so the pool does not block JVM exit.
     */
    private static final ForkJoinPool READ_POOL = new ForkJoinPool(
            Math.max(2, Runtime.getRuntime().availableProcessors()),
            pool -> {
                ForkJoinWorkerThread t = ForkJoinPool.defaultForkJoinWorkerThreadFactory.newThread(pool);
                t.setDaemon(true);
                t.setName("diesel-read-" + t.getPoolIndex());
                return t;
            },
            null, true);

    private static final int DEFAULT_BLOCK_SIZE = 1000;
    private static final long DEFAULT_PARALLEL_READ_THRESHOLD = 10000;

    private static final java.util.Properties ROOT_CONFIG = loadRootConfig();

    private final String tableName;
    private final List<String> columns;
    private final Map<String, Class<?>> columnTypes;
    private final RowReaderFactory rowReaderFactory;
    private final String configPrefix;
    private final boolean multiLineRows;
    private final RowArrays rowColumns;

    /** Rows are kept as compact Object[] arrays (prompt 36) so the index manager
     * shares the very same row objects as the storage instead of a second set of
     * per-row HashMaps. Value lookups go through {@link #rowColumns}. */
    private List<Object[]> rows = new ArrayList<>();
    private String primaryKeyColumn;
    private final NavigableMap<Object, Long> primaryKeyIndex = new TreeMap<>(KEY_ORDER);
    /**
     * Per-column secondary indexes: key → posting list of rowIds. The posting
     * collection is a {@link LinkedHashSet} (o2 CSV-6): insertion order equals
     * the old {@code ArrayList} append order, but {@code remove(rowId)} is
     * O(1) hash-lookup instead of an O(k) linear scan + arraycopy — the old
     * pattern made updateRow/deleteRow O(n²) under a low-cardinality key
     * (k = posting size ≈ O(n)).
     */
    private final Map<String, NavigableMap<Object, LinkedHashSet<Long>>> secondaryIndexes =
            new TreeMap<>(String.CASE_INSENSITIVE_ORDER);

    private long nextRowId = 0;
    // HashMap: only get/put/remove/size/clear are used (never a sorted
    // view), and the deleteRow shift loop touches this map once per shifted
    // row — TreeMap's O(log n) per put dominated mid-table deletes
    // (BatchDeleteIsONTest: ~80s -> ~10s for 20k mid deletes on 100k rows).
    private final Map<Long, Integer> rowIdToPosition = new HashMap<>();
    /**
     * Inverse of {@link #rowIdToPosition}: physical position → rowId
     * (o2 CSV-1). Kept in sync on every mutation so the reverse lookup is
     * O(1) instead of an O(n) entry-set scan (was O(n²) per createIndex /
     * updateRow / deleteRow loop).
     */
    private final Map<Integer, Long> positionToRowIdMap = new HashMap<>();
    private final Set<Long> deletedRowIds = new HashSet<>();
    private static final double COMPACTION_THRESHOLD = 0.25;

    /** Nesting depth of deferred bulk-update windows (prompt 35; depth
     * counter since o2 CSV-7). While {@code bulkDepth > 0} per-operation
     * index mutations are replaced by a single rebuild when the outermost
     * window closes. A depth counter (not a boolean) keeps nested windows
     * safe: the engine batch path opens one around a multi-row statement
     * while in-statement operations like {@code Table.compact()} open their
     * own inner window — an inner end must not close the outer one.
     * Not thread-safe: bulk mode must be driven by a single writer context
     * (e.g. under the table write lock). */
    private int bulkDepth;
    /** Whether the index state is stale since the bulk window opened. */
    private boolean bulkDirty;

    private final int blockSize;
    private final long parallelReadThreshold;

    private final AtomicBoolean deprecationLogged = new AtomicBoolean();

    private volatile LineIndexCache lineIndexCache;

    /**
     * @param tableName       the table name
     * @param columns         the ordered column names of the underlying schema
     * @param columnTypes     column name to type mapping of the underlying schema
     * @param rowReaderFactory factory opening a row reader for the storage format
     * @param configPrefix    namespace for {@code .block.size} and
     *                        {@code .parallel.read.threshold} config keys
     * @param multiLineRows   whether a single logical row can span several physical
     *                        lines (requires a pre-scan before parallel reading)
     */
    protected DelimitedIndexManager(String tableName, List<String> columns, Map<String, Class<?>> columnTypes,
                                    RowReaderFactory rowReaderFactory, String configPrefix, boolean multiLineRows) {
        this.tableName = tableName == null ? "" : tableName;
        this.columns = new ArrayList<>(columns == null ? List.of() : columns);
        this.columnTypes = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        if (columnTypes != null) {
            this.columnTypes.putAll(columnTypes);
        }
        this.rowReaderFactory = rowReaderFactory;
        this.configPrefix = configPrefix == null ? "" : configPrefix;
        this.multiLineRows = multiLineRows;
        this.rowColumns = new RowArrays(this.columns);
        this.blockSize = Math.max(1, readIntSetting("block.size", DEFAULT_BLOCK_SIZE));
        this.parallelReadThreshold = Math.max(1, readLongSetting("parallel.read.threshold", DEFAULT_PARALLEL_READ_THRESHOLD));
    }

    /** Returns the table name. */
    public String getTableName() {
        return tableName;
    }

    /** Returns the ordered column names of the underlying schema. */
    public List<String> getColumns() {
        return new ArrayList<>(columns);
    }

    // ─── Index construction ─────────────────────────────────────────

    /**
     * Adopts the given rows (as column-to-value maps, converted to compact
     * Object[] arrays internally) and builds the primary-key index. Any
     * previously configured indexes and cached blocks are discarded.
     *
     * @param data             the rows to index, or {@code null} for an empty table
     * @param primaryKeyColumn the primary-key column name, or {@code null} for none
     */
    public void buildIndexes(List<Map<String, Object>> data, String primaryKeyColumn) {
        List<Object[]> arrays = new ArrayList<>();
        if (data != null) {
            for (Map<String, Object> row : data) {
                arrays.add(rowColumns.fromMap(row));
            }
        }
        buildIndexesFromArrays(arrays, primaryKeyColumn);
    }

    /**
     * Adopts compact Object[] rows directly, sharing the row objects with the
     * storage instead of copying them into Map form. See
     * {@link #buildIndexes(List, String)}.
     */
    private void buildIndexesFromArrays(List<Object[]> data, String primaryKeyColumn) {
        this.rows = data != null ? new ArrayList<>(data) : new ArrayList<>();
        this.primaryKeyColumn = resolveColumn(primaryKeyColumn);
        this.primaryKeyIndex.clear();
        this.secondaryIndexes.clear();
        this.rowIdToPosition.clear();
        this.positionToRowIdMap.clear();
        this.deletedRowIds.clear();
        this.nextRowId = 0;
        reindex();
    }

    /**
     * Creates (or returns) a secondary index over the given column. The index
     * maps each non-null key to the row indexes holding it.
     *
     * @param column the column to index
     * @return {@code true} if the index is available afterwards
     */
    public boolean createIndex(String column) {
        String canonical = resolveColumn(column);
        if (canonical == null) {
            return false;
        }
        if (primaryKeyColumn != null && primaryKeyColumn.equalsIgnoreCase(canonical)) {
            return true;
        }
        if (secondaryIndexes.containsKey(canonical)) {
            return true;
        }
        NavigableMap<Object, LinkedHashSet<Long>> index = new TreeMap<>(KEY_ORDER);
        for (int i = 0; i < rows.size(); i++) {
            Long rid = positionToRowId(i);
            if (rid == null) {
                continue;
            }
            Object key = rowColumns.get(rows.get(i), canonical);
            if (key != null) {
                index.computeIfAbsent(key, k -> new LinkedHashSet<>()).add(rid);
            }
        }
        secondaryIndexes.put(canonical, index);
        return true;
    }

    /** Rebuilds the primary-key index and every secondary index from the current rows. */
    public void reindex() {
        primaryKeyIndex.clear();
        for (NavigableMap<Object, LinkedHashSet<Long>> index : secondaryIndexes.values()) {
            index.clear();
        }
        rowIdToPosition.clear();
        positionToRowIdMap.clear();
        deletedRowIds.clear();
        nextRowId = 0;
        for (int i = 0; i < rows.size(); i++) {
            long rid = nextRowId++;
            rowIdToPosition.put(rid, i);
            positionToRowIdMap.put(i, rid);
            insertIndexedRow(rows.get(i), rid);
        }
    }

    /**
     * Injects a new row into all maintained indexes.
     *
     * @param row  the compact array row
     * @param rowId the stable row identifier
     */
    public void insertIndexedRow(Object[] row, long rowId) {
        if (primaryKeyColumn != null) {
            Object key = rowColumns.get(row, primaryKeyColumn);
            if (key != null) {
                primaryKeyIndex.put(key, rowId);
            }
        }
        for (Map.Entry<String, NavigableMap<Object, LinkedHashSet<Long>>> entry : secondaryIndexes.entrySet()) {
            Object key = rowColumns.get(row, entry.getKey());
            if (key != null) {
                entry.getValue().computeIfAbsent(key, k -> new LinkedHashSet<>()).add(rowId);
            }
        }
    }

    /**
     * Appends a row at the given position (end of storage). Assigns a new
     * rowId and registers it in the position map. No position shifting.
     *
     * @param row      the row data as a column-to-value map
     * @param rowIndex the position (should be at the end)
     */
    public void appendIndexedRow(Map<String, Object> row, int rowIndex) {
        appendIndexedRowShared(rowColumns.fromMap(row), rowIndex);
    }

    /**
     * Appends a compact Object[] row, keeping the very same array object so the
     * storage and this manager observe one shared representation per row.
     */
    void appendIndexedRowShared(Object[] row, int rowIndex) {
        long rid = nextRowId++;
        rowIdToPosition.put(rid, rowIndex);
        positionToRowIdMap.put(rowIndex, rid);
        if (rowIndex >= rows.size()) {
            rows.add(row);
        } else {
            rows.add(rowIndex, row);
        }
        insertIndexedRow(row, rid);
    }

    /**
     * Removes a row from all maintained indexes.
     *
     * <p>Disassociation is O(1) per secondary index (o2 CSV-6): the posting
     * collection is a {@link LinkedHashSet}, so {@code remove(rowId)} is a
     * hash lookup. The previous {@code ArrayList.remove(Object)} scanned the
     * whole posting list — O(k) per index, O(n) under a low-cardinality key.
     *
     * @param row  the compact array row
     * @param rowId the stable row identifier to disassociate
     */
    public void removeIndexedRow(Object[] row, long rowId) {
        if (primaryKeyColumn != null) {
            Object key = rowColumns.get(row, primaryKeyColumn);
            if (key != null && rowId == primaryKeyIndex.getOrDefault(key, -1L)) {
                primaryKeyIndex.remove(key);
            }
        }
        for (Map.Entry<String, NavigableMap<Object, LinkedHashSet<Long>>> entry : secondaryIndexes.entrySet()) {
            Object key = rowColumns.get(row, entry.getKey());
            if (key == null) {
                continue;
            }
            LinkedHashSet<Long> ids = entry.getValue().get(key);
            if (ids != null) {
                ids.remove(rowId);
                if (ids.isEmpty()) {
                    entry.getValue().remove(key);
                }
            }
        }
    }

    /**
     * Updates a row in all maintained indexes at the given physical position.
     * The rowId stays the same; only the key-to-rowId mappings are refreshed.
     *
     * @param oldRow  the previous compact array row
     * @param rowIndex the physical position
     * @param newRow  the new compact array row
     */
    public void updateRow(Object[] oldRow, int rowIndex, Object[] newRow) {
        Long rid = positionToRowId(rowIndex);
        if (rid == null) {
            return;
        }
        removeIndexedRow(oldRow, rid);
        insertIndexedRow(newRow, rid);
    }

    // ─── Stable row-id: insertAt / deleteRow / compact ───────────────

    /**
     * Inserts a row at the given physical position, shifting all later
     * positions up by one. Assigns a new stable rowId. Index key→rowId
     * mappings for existing rows are <em>not</em> touched — only the
     * position map is updated. O(n) in the number of rows after the
     * insertion point.
     *
     * <p>Inside a bulk-update window (see {@link #beginBulkUpdate()}) the row
     * is added to the mirror list and the whole index state is deferred to the
     * single rebuild at {@link #endBulkUpdate()} — no position shifting and no
     * per-row index mutation. Querying the index before the window closes is
     * undefined.
     *
     * @param rowIndex the zero-based position at which to insert
     * @param row      the row data as a column-to-value map
     */
    public void insertAt(int rowIndex, Map<String, Object> row) {
        insertAtShared(rowIndex, rowColumns.fromMap(row));
    }

    /**
     * Inserts a compact Object[] row, keeping the very same array object as the
     * storage so both share one row representation. See
     * {@link #insertAt(int, Map)} for the semantics.
     */
    void insertAtShared(int rowIndex, Object[] row) {
        if (bulkDepth > 0) {
            rows.add(rowIndex, row);
            bulkDirty = true;
            return;
        }
        long rid = nextRowId++;
        rowIdToPosition.put(rid, rowIndex);
        if (rowIndex >= rows.size()) {
            // Append: no existing row sits at or after rowIndex, so no
            // stored position changes — skip the O(n) shift entirely.
            rows.add(row);
            positionToRowIdMap.put(rowIndex, rid); // o2 CSV-1
        } else {
            rows.add(rowIndex, row);
            // o2 CSV-1: shift via the inverse map instead of the O(n)
            // entry-set walk. Same O(n) worst case, but cache-friendlier
            // (contiguous Integer keys, no boxing of setValue) and it keeps
            // positionToRowIdMap in sync as a side effect. Walk downward so
            // each move p → p+1 lands in a slot vacated by the prior iteration.
            for (int p = rows.size() - 2; p >= rowIndex; p--) {
                Long rid2 = positionToRowIdMap.remove(p);
                if (rid2 != null) {
                    positionToRowIdMap.put(p + 1, rid2);
                    rowIdToPosition.put(rid2, p + 1);
                }
            }
            positionToRowIdMap.put(rowIndex, rid); // o2 CSV-1
        }
        insertIndexedRow(row, rid);
    }

    /**
     * Marks the row at the given physical position as deleted (tombstone).
     * Shifts all later positions down by one. Triggers a compaction when
     * the fraction of deleted rowIds exceeds {@link #COMPACTION_THRESHOLD}.
     *
     * <p>Inside a bulk-update window (see {@link #beginBulkUpdate()}) the row
     * is removed from the mirror list and the whole index state is deferred to
     * the single rebuild at {@link #endBulkUpdate()} — no position shifting
     * and no tombstone compaction. Querying the index before the window closes
     * is undefined.
     *
     * @param rowIndex the zero-based position of the row to delete
     */
    public void deleteRow(int rowIndex) {
        if (bulkDepth > 0) {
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
        positionToRowIdMap.remove(rowIndex); // o2 CSV-1
        deletedRowIds.add(rid);
        // o2 CSV-1: shift via the inverse map (mirror of insertAtShared).
        for (int p = rowIndex; p < rows.size(); p++) {
            Long rid2 = positionToRowIdMap.remove(p + 1);
            if (rid2 != null) {
                positionToRowIdMap.put(p, rid2);
                rowIdToPosition.put(rid2, p);
            }
        }
        int liveRows = positionToRowIdMap.size();
        if (liveRows > 0 && (double) deletedRowIds.size() / liveRows > COMPACTION_THRESHOLD) {
            compact();
        }
    }

    /**
     * Full rebuild: clears all tombstones, reassigns rowIds sequentially,
     * and rebuilds every index from scratch.
     */
    public void compact() {
        reindex();
    }

    /** Returns the number of tombstoned (deleted) rowIds pending compaction. */
    public int getDeletedCount() {
        return deletedRowIds.size();
    }

    /**
     * Disassociates the index entries of rows the caller identified as dead
     * (the vacuum's physical reclamation step). Unlike
     * {@link #deleteRow(int)} this performs <b>no</b> position shifting and
     * touches neither the mirror row list nor the tombstone accounting: the
     * caller immediately follows this call with a full rebuild
     * ({@code Table.compact()}), which reindexes every surviving row and
     * reassigns rowIds from scratch. Until that rebuild the position mappings
     * of live rows stay valid because dead rows are still physically present
     * in the storage file.
     *
     * <p>No-op inside a bulk-update window. Must be called while the owning
     * table's write lock is held.
     *
     * @param deadPositions physical row positions whose entries are removed
     * @return the number of rowIds disassociated from the indexes
     */
    public int removeDeadEntries(Set<Integer> deadPositions) {
        if (bulkDepth > 0 || deadPositions == null || deadPositions.isEmpty()) {
            return 0;
        }
        List<Long> deadRowIds = new ArrayList<>(deadPositions.size());
        // o2 CSV-1/TSV-7: resolve dead positions via the inverse map in O(d)
        // instead of walking every rowIdToPosition entry (was O(n) even for
        // a tiny deadPositions set).
        for (int pos : deadPositions) {
            Long rid = positionToRowIdMap.get(pos);
            if (rid != null) {
                deadRowIds.add(rid);
            }
        }
        for (Long rid : deadRowIds) {
            Integer pos = rowIdToPosition.remove(rid);
            if (pos == null) {
                continue;
            }
            positionToRowIdMap.remove(pos); // o2 CSV-1
            Object[] row = (pos >= 0 && pos < rows.size()) ? rows.get(pos) : null;
            if (row != null) {
                removeIndexedRow(row, rid);
            }
        }
        return deadRowIds.size();
    }

    // ─── Deferred bulk updates (prompt 35) ─────────────────────────

    /**
     * Enters a deferred bulk-update window. Until the outermost
     * {@link #endBulkUpdate()} is called, {@link #insertAt(int, Map)} and
     * {@link #deleteRow(int)} only mutate the mirror row list and mark the
     * index state dirty, deferring all position shifting and rebuilds to the
     * single rebuild that closes the outermost window. Index state is not
     * query-consistent while the window is open. Windows nest (o2 CSV-7): an
     * inner begin/end pair only bumps/lowers the depth, the deferred rebuild
     * runs when the depth returns to zero.
     */
    public void beginBulkUpdate() {
        bulkDepth++;
    }

    /**
     * Leaves a deferred bulk-update window. When the depth returns to zero
     * this performs the single index rebuild accumulated while dirty,
     * restoring a query-consistent state (rowIds reassigned, positions and
     * tombstones recomputed, every index rebuilt). Must be paired with
     * {@link #beginBulkUpdate()}, even on exceptional paths.
     */
    public void endBulkUpdate() {
        if (bulkDepth > 0) {
            bulkDepth--;
        }
        if (bulkDepth == 0 && bulkDirty) {
            bulkDirty = false;
            reindex();
        }
    }

    /** Returns whether a deferred bulk-update window is currently open. */
    public boolean isBulkUpdating() {
        return bulkDepth > 0;
    }

    /**
     * Adopts a wholesale row replacement for indexing. Outside a bulk-update
     * window this is a full immediate rebuild (the behaviour of
     * {@link #buildIndexes(List, String)}). Inside one the new rows are snapped
     * into the mirror list without rebuilding the indexes, which happens once
     * at {@link #endBulkUpdate()}.
     *
     * @param data             the rows to index, or {@code null} for an empty table
     * @param primaryKeyColumn the primary-key column name, or {@code null} for none
     */
    public void markIndexDirty(List<Map<String, Object>> data, String primaryKeyColumn) {
        if (bulkDepth == 0) {
            buildIndexes(data, primaryKeyColumn);
            return;
        }
        List<Object[]> arrays = new ArrayList<>();
        if (data != null) {
            for (Map<String, Object> row : data) {
                arrays.add(rowColumns.fromMap(row));
            }
        }
        markIndexDirtyFromArrays(arrays, primaryKeyColumn);
    }

    /**
     * Adopts a wholesale replacement of compact Object[] rows. Outside a
     * bulk-update window this is a full immediate rebuild; inside one the new
     * rows are snapped into the mirror list (sharing the storage's arrays) and
     * the indexes are rebuilt once at {@link #endBulkUpdate()}.
     */
    void markIndexDirtyFromArrays(List<Object[]> data, String primaryKeyColumn) {
        if (bulkDepth == 0) {
            buildIndexesFromArrays(data, primaryKeyColumn);
            return;
        }
        this.rows = data != null ? new ArrayList<>(data) : new ArrayList<>();
        this.primaryKeyColumn = resolveColumn(primaryKeyColumn);
        bulkDirty = true;
    }

    // ─── Internal row-id helpers ────────────────────────────────────

    /**
     * Returns the rowId at the given physical position, or {@code null}
     * if no mapping exists (e.g. after a raw list mutation without an
     * index sync). O(1) via the inverse map (o2 CSV-1) — was an O(n)
     * entry-set scan, which made createIndex/updateRow/deleteRow O(n²)
     * when driven in a row loop.
     */
    private Long positionToRowId(int position) {
        return positionToRowIdMap.get(position);
    }

    /**
     * Translates a collection of rowIds into their current physical
     * positions, sorted ascending, omitting any rowIds whose position
     * is unknown.
     */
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

    // ─── Index queries ───────────────────────────────────────────────

    /** Returns the configured primary-key column, or {@code null}. */
    public String getPrimaryKeyColumn() {
        return primaryKeyColumn;
    }

    /** Returns the column names that have a maintained index. */
    public List<String> getIndexColumns() {
        List<String> result = new ArrayList<>();
        if (primaryKeyColumn != null) {
            result.add(primaryKeyColumn);
        }
        result.addAll(secondaryIndexes.keySet());
        return result;
    }

    /**
     * Exact primary-key search, {@code O(log n)}.
     *
     * @param key the primary-key value
     * @return the matching row index, or an empty list when absent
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
     * Exact equality search over the primary-key or a secondary index.
     *
     * @param column the column to search (case-insensitive)
     * @param key    the value to look up
     * @return the matching row indexes, possibly empty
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
            return List.of();
        }
        Set<Long> ids = index.get(key);
        return ids == null ? List.of() : translateRowIdsToPositions(ids);
    }

    /**
     * Inclusive range search over the primary-key or a secondary index.
     *
     * @param column the column to search (case-insensitive)
     * @param low    the inclusive lower bound, or {@code null} for open-ended
     * @param high   the inclusive upper bound, or {@code null} for open-ended
     * @return the matching row indexes, possibly empty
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
            return List.of();
        }
        return collectPositions(subRange(index, low, high));
    }

    // ─── Block slicing (deprecated cache API, prompt 33) ───────────────

    /** Returns the number of fixed-size blocks the current rows are split into. */
    public int getNumBlocks() {
        int count = rowIdToPosition.size();
        if (count == 0) {
            return 0;
        }
        return (count + blockSize - 1) / blockSize;
    }

    /** Returns the number of rows per block. */
    public int getBlockSize() {
        return blockSize;
    }

    /** Returns the current row count. */
    public int getRowCount() {
        return rowIdToPosition.size();
    }

    /**
     * Deprecated stub (prompt 33): the LRU block cache layer was removed
     * because rows are already fully in memory and the cache never performed
     * real I/O. Returns a fresh on-demand slice of the in-memory rows without
     * caching.
     *
     * @param blockIndex the zero-based block index
     * @return a new block holding the rows of the given slice
     * @deprecated since prompt 33 — LRU block cache removed; rows are fully
     *     in memory and blocks are sliced on demand. No replacement needed.
     *     Retained for API compatibility; logs a deprecation warning.
     */
    @Deprecated(since = "3.0.64", forRemoval = false)
    public Block getBlock(int blockIndex) {
        int numBlocks = getNumBlocks();
        if (blockIndex < 0 || blockIndex >= numBlocks) {
            throw new IndexOutOfBoundsException("Block index " + blockIndex + " out of range [0, " + numBlocks + ")");
        }
        logDeprecated("getBlock(int)");
        int from = blockIndex * blockSize;
        int to = Math.min(from + blockSize, rows.size());
        List<Map<String, Object>> blockRows = new ArrayList<>();
        List<Object[]> slice = rows.subList(from, Math.max(from, to));
        for (Object[] row : slice) {
            blockRows.add(rowColumns.toMap(row));
        }
        return new Block(blockIndex, blockRows);
    }

    /**
     * Deprecated stub (prompt 33): assembles the blocks sequentially on demand.
     *
     * @return the blocks in ascending block order
     * @deprecated since prompt 33 — LRU block cache removed; blocks are assembled
     *     sequentially on demand. No replacement needed. Retained for API
     *     compatibility; logs a deprecation warning.
     */
    @Deprecated(since = "3.0.64", forRemoval = false)
    public List<Block> loadAllBlocksParallel() {
        logDeprecated("loadAllBlocksParallel()");
        int numBlocks = getNumBlocks();
        List<Block> result = new ArrayList<>(numBlocks);
        for (int i = 0; i < numBlocks; i++) {
            result.add(getBlock(i));
        }
        return result;
    }

    /** Deprecated stub: the block cache no longer exists, so hits are always zero.
     * @deprecated since prompt 33 — block cache removed; cache hits are always zero.
     *     No replacement needed. Retained for API compatibility; logs a deprecation warning.
     */
    @Deprecated(since = "3.0.64", forRemoval = false)
    public long getCacheHitCount() {
        logDeprecated("getCacheHitCount()");
        return 0;
    }

    /** Deprecated stub: the block cache no longer exists, so misses are always zero.
     * @deprecated since prompt 33 — block cache removed; cache misses are always zero.
     *     No replacement needed. Retained for API compatibility; logs a deprecation warning.
     */
    @Deprecated(since = "3.0.64", forRemoval = false)
    public long getCacheMissCount() {
        logDeprecated("getCacheMissCount()");
        return 0;
    }

    /** Deprecated no-op stub: there is no cache to invalidate.
     * @deprecated since prompt 33 — block cache removed; there is no cache to invalidate.
     *     No replacement needed. Retained for API compatibility; logs a deprecation warning.
     */
    @Deprecated(since = "3.0.64", forRemoval = false)
    public void invalidateCache() {
        logDeprecated("invalidateCache()");
    }

    /** Logs a deprecation warning once per manager instance. */
    private void logDeprecated(String method) {
        if (deprecationLogged.compareAndSet(false, true)) {
            LOGGER.warn("DEPRECATED: {}.{} is a stub — the LRU block cache layer was removed "
                            + "in prompt 33 because rows are already fully in memory; blocks are sliced on demand",
                    getClass().getSimpleName(), method);
        }
    }

    // ─── Parallel file reading ───────────────────────────────────────

    /**
     * Reads the whole delimited file. Uses parallel chunk readers on the shared
     * daemon pool when the file is large enough, otherwise falls back to a single
     * sequential pass.
     *
     * <p>The parallel path (prompt 34) is driven by a single byte-level
     * pre-scan ({@link #preScan(File)}) that records the file offset of every
     * data line and detects physical lines that continue an unterminated
     * multi-line logical row. Data lines are then partitioned by offset ranges
     * instead of line counts: each task reads only the bytes of its own range
     * once, so the total I/O stays close to the file size and rows are never
     * re-read from the beginning per partition.
     *
     * @param filePath the path to the delimited file
     * @return the decoded rows in file order
     * @throws IOException on I/O errors
     */
    public List<Map<String, Object>> loadFromFileParallel(String filePath) throws IOException {
        return toMaps(loadFromFileParallelArrays(filePath));
    }

    public List<Object[]> loadFromFileParallelArrays(String filePath) throws IOException {
        File file = new File(filePath);
        if (!file.exists() || !file.isFile()) {
            return List.of();
        }
        CompressionFactory.ResolvedDelimitedFile ref =
                CompressionFactory.resolveActual(file, configPrefix + ".compression.codec");
        if (ref.compressed()) {
            return loadFromFileSequentialArrays(ref.file().getPath());
        }
        file = ref.file();
        LineIndex lineIndex = preScan(file);
        long totalRows = lineIndex.dataLineCount();
        if (totalRows == 0) {
            return List.of();
        }
        if (totalRows < parallelReadThreshold) {
            return loadFromFileSequentialArrays(filePath);
        }
        if (lineIndex.hasMultiLineRows) {
            return loadFromFileSequentialArrays(filePath);
        }
        if (totalRows > Integer.MAX_VALUE) {
            return loadFromFileSequentialArrays(filePath);
        }
        int[] columnMapping = readHeaderMapping(file);
        long[] offsets = lineIndex.dataLineOffsets;
        int partitions = Math.min(READ_POOL.getParallelism(),
                (int) Math.min((totalRows + blockSize - 1) / blockSize, Integer.MAX_VALUE));
        List<Callable<List<Object[]>>> tasks = new ArrayList<>(partitions);
        for (int p = 0; p < partitions; p++) {
            long startLine = (totalRows * p) / partitions;
            long endLine = (totalRows * (p + 1)) / partitions;
            if (endLine <= startLine) {
                continue;
            }
            long byteStart = offsets[(int) startLine];
            long byteEnd = endLine < totalRows ? offsets[(int) endLine] : file.length();
            long firstDataLine = startLine + 2;
            tasks.add(new ByteRangeTask(file, byteStart, byteEnd, firstDataLine, columnMapping));
        }
        List<Object[]> result = new ArrayList<>((int) Math.min(totalRows, Integer.MAX_VALUE));
        try {
            for (Future<List<Object[]>> future : READ_POOL.invokeAll(tasks)) {
                result.addAll(future.get());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CompletionException("Parallel file read interrupted", e);
        } catch (ExecutionException e) {
            throw new CompletionException("Parallel file read failed", e.getCause());
        }
        return result;
    }

    /**
     * Reads the whole delimited file with a single sequential pass. Uses the
     * byte fast path: the file (or decompressed stream) is read fully, decoded
     * once and split into physical lines before the rows are decoded.
     */
    public List<Object[]> loadFromFileSequentialArrays(String filePath) throws IOException {
        File file = new File(filePath);
        if (!file.exists() || !file.isFile()) {
            return List.of();
        }
        CompressionFactory.ResolvedDelimitedFile ref =
                CompressionFactory.resolveActual(file, configPrefix + ".compression.codec");
        Charset charset = StorageConfig.getCharset();
        // Use byte[] fast path only for CSV (not TSV, which has backslash escaping and sentinel mode)
        if (isByteFastPathCompatible(charset) && !ref.compressed() && !configPrefix.startsWith("tsv")) {
            byte[] bytes = DelimitedContent.readAllBytes(ref.file(), ref.codec());
            return DelimitedByteParser.parse(bytes, charset, columns, columnTypes,
                    (byte) ',', (byte) '"', file.getPath());
        }
        return DelimitedContent.readAllArrays(ref.file(), ref.codec(), columns, columnTypes,
                rowReaderFactory, charset);
    }

    /**
     * Returns true if the charset is compatible with the byte[] fast path.
     */
    private static boolean isByteFastPathCompatible(Charset cs) {
        return cs == StandardCharsets.US_ASCII
                || cs == StandardCharsets.ISO_8859_1
                || cs == StandardCharsets.UTF_8;
    }

    /** Reads the whole delimited file with a single sequential pass. */
    public List<Map<String, Object>> loadFromFileSequential(String filePath) throws IOException {
        return toMaps(loadFromFileSequentialArrays(filePath));
    }

    private List<Map<String, Object>> toMaps(List<Object[]> arrays) {
        List<Map<String, Object>> maps = new ArrayList<>(arrays.size());
        for (Object[] array : arrays) {
            maps.add(rowColumns.toMap(array));
        }
        return maps;
    }

    /**
     * Loads the delimited file (parallel when beneficial) and builds the
     * primary-key index.
     *
     * @param filePath         the path to the delimited file
     * @param primaryKeyColumn the primary-key column, or {@code null} for none
     * @param parallel         whether to allow the parallel read path
     * @return the decoded rows
     * @throws IOException on I/O errors
     */
    public List<Map<String, Object>> loadAndIndex(String filePath, String primaryKeyColumn, boolean parallel)
            throws IOException {
        List<Map<String, Object>> loaded = parallel
                ? loadFromFileParallel(filePath)
                : loadFromFileSequential(filePath);
        buildIndexes(loaded, primaryKeyColumn);
        return loaded;
    }

    // ─── Byte-offset pre-scan (prompt 34) ────────────────────────────

    /**
     * Returns the cached {@link LineIndex} for the file, re-scanning only when
     * the file's mtime or size no longer matches the cached snapshot. The scan
     * reads the file bytes once, records the byte offset of every data line and
     * detects multi-line physical rows, so it replaces the former two full-line
     * scans ({@code countDataLines} + the multi-line probe).
     *
     * @param file the delimited file
     * @return the line index of the file
     * @throws IOException on I/O errors
     */
    private LineIndex preScan(File file) throws IOException {
        LineIndexCache cached = lineIndexCache;
        if (cached != null && cached.matches(file)) {
            return cached.index;
        }
        LineIndex index = scanLines(file);
        try {
            lineIndexCache = new LineIndexCache(file.getAbsolutePath(), file.lastModified(), file.length(), index);
        } catch (SecurityException ignored) {
            LOGGER.trace("Security exception when caching line index, proceeding without cache", ignored);
        }
        return index;
    }

    /**
     * Single byte-level pass over the file: splits physical lines exactly like
     * {@link BufferedReader#readLine()} ({@code \n}, {@code \r\n} and lone
     * {@code \r} terminators) and records the byte offset of each data line
     * start (the header is the first physical line and is skipped). When the
     * format can embed line breaks inside a logical row, every data line is
     * also probed via {@link #lineEndsInsideMultilineRow(String)}.
     */
    private static final class OffsetBuffer {
        private long[] offsets;
        private int count;
        private boolean hasMultiLine;

        OffsetBuffer(int capacity) {
            offsets = new long[capacity];
        }

        void add(long offset) {
            if (count == offsets.length) {
                offsets = grow(offsets);
            }
            offsets[count++] = offset;
        }

        void noteMultiLine(boolean multiLine) {
            hasMultiLine |= multiLine;
        }

        long[] trimmed() {
            return count == offsets.length ? offsets : java.util.Arrays.copyOf(offsets, count);
        }
    }

    private LineIndex scanLines(File file) throws IOException {
        byte[] bytes;
        try (InputStream in = new java.io.BufferedInputStream(new FileInputStream(file))) {
            bytes = in.readAllBytes();
        }
        java.nio.charset.Charset charset = StorageConfig.getCharset();
        OffsetBuffer buffer = new OffsetBuffer(1024);
        int lineStart = 0;
        int i = 0;
        while (i < bytes.length) {
            byte b = bytes[i];
            if (b == (byte) '\r' || b == (byte) '\n') {
                if (lineStart > 0) {
                    buffer.add(lineStart);
                    buffer.noteMultiLine(checkMultiLine(bytes, lineStart, i, charset));
                }
                i = advancePastTerminator(bytes, i);
                lineStart = i;
            } else {
                i += 1;
            }
        }
        if (lineStart > 0 && lineStart < bytes.length) {
            buffer.add(lineStart);
            buffer.noteMultiLine(checkMultiLine(bytes, lineStart, bytes.length, charset));
        }
        return new LineIndex(buffer.trimmed(), buffer.hasMultiLine);
    }

    private boolean checkMultiLine(byte[] bytes, int lineStart, int lineEnd,
                                   java.nio.charset.Charset charset) {
        if (!multiLineRows) {
            return false;
        }
        String text = new String(bytes, lineStart, lineEnd - lineStart, charset);
        return lineEndsInsideMultilineRow(text);
    }

    private static int advancePastTerminator(byte[] bytes, int i) {
        if (bytes[i] == (byte) '\r' && i + 1 < bytes.length && bytes[i + 1] == (byte) '\n') {
            return i + 2;
        }
        return i + 1;
    }

    private static long[] grow(long[] array) {
        return java.util.Arrays.copyOf(array, array.length * 2);
    }

    /**
     * Parses the file header once and returns the header-to-schema column
     * mapping shared by every partition reader. Consumes only the first
     * physical line; the header is not re-read per partition.
     */
    private int[] readHeaderMapping(File file) throws IOException {
        try (BufferedReader bufferedReader = StorageConfig.newReader(file);
             DelimitedRowReader reader = rowReaderFactory.create(LineSource.over(bufferedReader), columns, columnTypes)) {
            reader.readHeader();
            int[] mapping = reader.columnMapping();
            if (mapping == null) {
                throw new IOException("Header was not parsed for parallel read");
            }
            return mapping;
        }
    }

    /**
     * Format-specific hook consulted by the byte pre-scan: returns whether the
     * given physical line text ends inside a logical row that continues on the
     * next physical line (e.g. an unterminated CSV quoted field). The default
     * assumes every physical line is a complete row.
     *
     * @param physicalLine the decoded text of one physical line
     * @return {@code true} when the line must not be treated as a row boundary
     */
    protected boolean lineEndsInsideMultilineRow(String physicalLine) {
        return false;
    }

    // ─── Internal helpers ────────────────────────────────────────────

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
            } else if (value instanceof Iterable<?> ids) { // o2 CSV-6: posting lists are LinkedHashSet now — List check would silently drop them
                for (Object id : ids) {
                    if (id instanceof Long rid) {
                        rowIds.add(rid);
                    }
                }
            }
        }
        return translateRowIdsToPositions(rowIds);
    }

    private static java.util.Properties loadRootConfig() {
        java.util.Properties props = new java.util.Properties();
        try {
            File configFile = new File(ErrorMessages.CONFIG_FILE);
            if (configFile.exists()) {
                try (FileInputStream fis = new FileInputStream(configFile)) {
                    props.load(fis);
                }
            }
        } catch (Exception ignored) {
            LOGGER.debug("Config error for index manager, using defaults: {}", ignored.getMessage());
        }
        return props;
    }

    private int readIntSetting(String suffix, int defaultValue) {
        String override = System.getProperty(configPrefix + "." + suffix);
        if (override != null) {
            try {
                return Integer.parseInt(override.trim());
            } catch (NumberFormatException ignored) {
                LOGGER.debug("Invalid int value for override: " + override + ", trying config", ignored);
            }
        }
        String configured = ROOT_CONFIG.getProperty(configPrefix + "." + suffix);
        if (configured != null) {
            try {
                return Integer.parseInt(configured.trim());
            } catch (NumberFormatException ignored) {
                LOGGER.debug("Invalid int value for configured setting: " + configured + ", using default", ignored);
            }
        }
        return defaultValue;
    }

    private long readLongSetting(String suffix, long defaultValue) {
        String override = System.getProperty(configPrefix + "." + suffix);
        if (override != null) {
            try {
                return Long.parseLong(override.trim());
            } catch (NumberFormatException ignored) {
                LOGGER.debug("Invalid long value for override: " + override + ", trying config", ignored);
            }
        }
        String configured = ROOT_CONFIG.getProperty(configPrefix + "." + suffix);
        if (configured != null) {
            try {
                return Long.parseLong(configured.trim());
            } catch (NumberFormatException ignored) {
                LOGGER.debug("Invalid long value for configured setting: " + configured + ", using default", ignored);
            }
        }
        return defaultValue;
    }

    /** The result of the byte-offset pre-scan: the file offset of every data
     * line start plus a flag for multi-line logical rows. */
    private static final class LineIndex {
        final long[] dataLineOffsets;
        final boolean hasMultiLineRows;

        LineIndex(long[] dataLineOffsets, boolean hasMultiLineRows) {
            this.dataLineOffsets = dataLineOffsets;
            this.hasMultiLineRows = hasMultiLineRows;
        }

        int dataLineCount() {
            return dataLineOffsets.length;
        }
    }

    /** Cached pre-scan keyed by the file identity, mtime and size. */
    private static final class LineIndexCache {
        final String path;
        final long lastModified;
        final long length;
        final LineIndex index;

        LineIndexCache(String path, long lastModified, long length, LineIndex index) {
            this.path = path;
            this.lastModified = lastModified;
            this.length = length;
            this.index = index;
        }

        boolean matches(File file) {
            return path.equals(file.getAbsolutePath())
                    && lastModified == file.lastModified()
                    && length == file.length();
        }
    }

    /**
     * Reads one byte-offset partition of a delimited file. Positions a
     * {@link FileChannel} at the byte offset of the partition's first data line
     * and reads exactly the bytes up to the next line boundary (or EOF), so no
     * line is ever re-read from the file start. The header-to-schema column
     * mapping is parsed once by the main thread and shared by all partitions.
     */
    private final class ByteRangeTask implements Callable<List<Object[]>> {
        private final File file;
        private final long byteStart;
        private final long byteEnd;
        private final long firstDataLine;
        private final int[] columnMapping;

        ByteRangeTask(File file, long byteStart, long byteEnd, long firstDataLine, int[] columnMapping) {
            this.file = file;
            this.byteStart = byteStart;
            this.byteEnd = byteEnd;
            this.firstDataLine = firstDataLine;
            this.columnMapping = columnMapping;
        }

        @Override
        public List<Object[]> call() {
            try (FileChannel channel = FileChannel.open(file.toPath())) {
                long span = byteEnd - byteStart;
                if (span > Integer.MAX_VALUE) {
                    throw new IOException("Read partition too large: " + span + " bytes");
                }
                byte[] chunk = new byte[(int) span];
                ByteBuffer buffer = ByteBuffer.wrap(chunk);
                int position = 0;
                while (buffer.hasRemaining()) {
                    int n = channel.read(buffer, byteStart + position);
                    if (n < 0) {
                        break;
                    }
                    position += n;
                }
                Charset charset = StorageConfig.getCharset();
                if (isByteFastPathCompatible(charset) && !configPrefix.startsWith("tsv")) {
                    return DelimitedByteParser.parseRange(new DelimitedByteParser.ParseContext(chunk, charset,
                            columns, columnTypes, columnMapping,
                            (byte) ',', (byte) '"', file.getPath()), 0, position);
                }
                try (BufferedReader bufferedReader = new BufferedReader(
                        new InputStreamReader(new ByteArrayInputStream(chunk, 0, position), charset));
                     DelimitedRowReader reader = rowReaderFactory.create(LineSource.over(bufferedReader),
                             columns, columnTypes)) {
                    reader.initPartition(columnMapping, firstDataLine);
                    List<Object[]> blockRows = new ArrayList<>();
                    while (reader.hasNext()) {
                        Object[] row = reader.nextArray();
                        if (row != null) {
                            blockRows.add(row);
                        }
                    }
                    return blockRows;
                }
            } catch (IOException e) {
                throw new CompletionException("Failed to read delimited byte range " + byteStart + ".." + byteEnd, e);
            }
        }
    }

    /** A slice of rows produced by the deprecated block API. Holds the block
     * index and the rows within the block, in ascending row order.
     */
    public static final class Block {
        private final int blockIndex;
        private final List<Map<String, Object>> rows;

        Block(int blockIndex, List<Map<String, Object>> rows) {
            this.blockIndex = blockIndex;
            this.rows = rows;
        }

        /** Returns the zero-based block index. */
        public int getBlockIndex() {
            return blockIndex;
        }

        /** Returns the rows contained in this block. */
        public List<Map<String, Object>> getRows() {
            return rows;
        }
    }
}