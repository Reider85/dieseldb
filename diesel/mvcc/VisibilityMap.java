package diesel.mvcc;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Per-table visibility map used as a constant-time fast path by MVCC readers.
 *
 * <p>DieselDB stores user rows in a row list, not in physical heap pages, so a
 * "page" here is a logical block of {@link #DEFAULT_ROWS_PER_PAGE} consecutive
 * raw row indexes. For every page the map tracks two facts:
 *
 * <ul>
 *   <li>{@code pending} — at least one row on the page has an uncommitted change;</li>
 *   <li>{@code maxCommitCsn} — the newest commit CSN among the page's rows.</li>
 * </ul>
 *
 * <p>A row is definitely visible to a reader when its page is not pending and
 * its newest commit is not newer than the reader's snapshot. In that case
 * {@link diesel.Table#isRowVisibleToReader(int)} and
 * {@link diesel.Table#getVisibleRowForReader(int)} can skip the per-row MVCC
 * predicates. Everything else takes the normal (provably equivalent) slow path.
 *
 * <p>The map is deliberately <em>not</em> persisted: {@code rowVersions} is
 * transient too, and after restart every row is committed, so a fresh map
 * starts in the "all committed" state.
 */
public final class VisibilityMap {

    /** Number of consecutive raw row indexes represented by one logical page. */
    public static final int DEFAULT_ROWS_PER_PAGE = 1024;

    private final String tableName;
    private final int rowsPerPage;
    private final boolean enabled;

    private final ConcurrentHashMap<Integer, AtomicBoolean> pendingPages = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Integer, AtomicLong> maxCommitCsn = new ConcurrentHashMap<>();

    public VisibilityMap(String tableName) {
        this(tableName, DEFAULT_ROWS_PER_PAGE, true);
    }

    public VisibilityMap(String tableName, int rowsPerPage, boolean enabled) {
        if (rowsPerPage <= 0) {
            throw new IllegalArgumentException("rowsPerPage must be positive");
        }
        this.tableName = tableName;
        this.rowsPerPage = rowsPerPage;
        this.enabled = enabled;
    }

    /** @return the logical page containing the given raw row index */
    public int pageOf(int rowIndex) {
        return Math.max(0, rowIndex) / rowsPerPage;
    }

    public int getRowsPerPage() {
        return rowsPerPage;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public String getTableName() {
        return tableName;
    }

    /** Called when a row gets an uncommitted INSERT/UPDATE/DELETE change. */
    public void markPending(int rowIndex) {
        if (!enabled) {
            return;
        }
        pendingPages.computeIfAbsent(pageOf(rowIndex), key -> new AtomicBoolean()).set(true);
    }

    /** Called when a row's pending changes are committed at {@code commitCsn}. */
    public void markCommitted(int rowIndex, long commitCsn) {
        if (!enabled) {
            return;
        }
        int page = pageOf(rowIndex);
        maxCommitCsn.computeIfAbsent(page, key -> new AtomicLong()).accumulateAndGet(commitCsn, Math::max);
        pendingPages.computeIfAbsent(page, key -> new AtomicBoolean()).set(false);
    }

    /** Called when a row's pending changes are rolled back. */
    public void markAborted(int rowIndex) {
        if (!enabled) {
            return;
        }
        pendingPages.computeIfAbsent(pageOf(rowIndex), key -> new AtomicBoolean()).set(false);
    }

    /**
     * True only when the row's page has no pending change and no commit newer
     * than {@code snapshotCsn}. A {@code false} answer is always safe: the
     * caller then performs the full per-row MVCC check.
     */
    public boolean isVisibleToReader(int rowIndex, long snapshotCsn) {
        if (!enabled) {
            return false;
        }
        int page = pageOf(rowIndex);
        AtomicBoolean pending = pendingPages.get(page);
        if (pending != null && pending.get()) {
            return false;
        }
        AtomicLong committed = maxCommitCsn.get(page);
        return (committed == null ? 0L : committed.get()) <= snapshotCsn;
    }

    /** Independent snapshot of this map, used by copy-on-write table copies. */
    public VisibilityMap copy() {
        VisibilityMap copy = new VisibilityMap(tableName, rowsPerPage, enabled);
        for (Map.Entry<Integer, AtomicBoolean> entry : pendingPages.entrySet()) {
            copy.pendingPages.put(entry.getKey(), new AtomicBoolean(entry.getValue().get()));
        }
        for (Map.Entry<Integer, AtomicLong> entry : maxCommitCsn.entrySet()) {
            copy.maxCommitCsn.put(entry.getKey(), new AtomicLong(entry.getValue().get()));
        }
        return copy;
    }

    /** Drops every page flag (restart bootstrap, ALTER and compaction rebuild). */
    public void reset() {
        pendingPages.clear();
        maxCommitCsn.clear();
    }

    /** @return number of pages currently carrying a pending change */
    public int pendingPageCount() {
        int count = 0;
        for (AtomicBoolean pending : pendingPages.values()) {
            if (pending.get()) {
                count++;
            }
        }
        return count;
    }

    /** @return the newest commit CSN recorded for a page (0 when untouched) */
    public long maxCommitCsn(int page) {
        AtomicLong value = maxCommitCsn.get(page);
        return value == null ? 0L : value.get();
    }
}
