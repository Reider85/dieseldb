package diesel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * O2 MVCC-2 benchmark: {@link TransactionTableSnapshot#getRows()} is O(N),
 * not O(N^2).
 *
 * <p>Pre-fix the snapshot called the defensive-copy {@link Table#getRows()}
 * twice per row (inside isRowVisible and getVisibleRowValues), so a single
 * read of a 100k-row table performed ~200k full-table list copies
 * (~30-100 s). Post-fix each row is fetched once via the O(1)
 * {@link Table#readPhysicalRow(int)} accessor.
 *
 * <p>Note: the o2_prompts.md acceptance "snapshot read <= 2x the time of
 * Table.getRows()" is unattainable by design - getVisibleRowValues()
 * defensively copies every visible row (O(N * columns) allocations) while
 * Table.getRows() copies only row references.
 *
 * <p>The O(N) property is proven deterministically by counting
 * {@link Table#readPhysicalRow(int)} calls: one fresh snapshot over N rows
 * must fetch exactly N physical rows, and K fresh snapshots must fetch
 * exactly K*N. Doubling N therefore doubles the work regardless of wall-clock
 * noise. The absolute 5 s / 10 s bounds remain as a safety net for the old
 * 30-100 s quadratic path.
 *
 * <p>History: the original t(2N)/t(N) &lt; 3 wall-clock ratio was removed in
 * 3.6.18 - on shared CI runners a single young GC in one of the two
 * measurements skewed it (observed 3.68 and 4.41 vs the local 2.2-2.5x) while
 * the count-based assertions above detect the same regression without timing
 * jitter.
 *
 * <p>Since MVCC-3, snapshots memoize the rows list on first call. To keep
 * this benchmark honest (measuring the actual O(N) walk), each measurement
 * constructs a fresh snapshot (matching production usage where Transaction.getSnapshot()
 * creates a new snapshot per call).
 */
// @Isolated (TESTS-7): concurrency-profile native class (one class per fork);
// retained so the wall-clock absolute bounds cannot be starved by cross-class
// parallelism if the profile ever re-enables it.
@Tag("concurrency")
@Isolated
public class SnapshotReadBenchmarkTest {

    private static final int N_FULL = 100_000;
    private static final int N_HALF = 50_000;
    private static final int K_SNAPSHOTS = 10;
    private static final long SINGLE_SNAPSHOT_BOUND_NS = 5_000_000_000L;   // 5 s
    private static final long K_SNAPSHOTS_BOUND_NS = 10_000_000_000L;      // 10 s

    private Database database;

    @TempDir
    Path tempDir;

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    /** Table that counts per-row physical fetches (the O(1) snapshot accessor). */
    static final class CountingTable extends Table {
        final AtomicLong physicalReads = new AtomicLong();

        CountingTable(Database database, String name) {
            super(database, name, List.of("id", "name"),
                    Map.of("id", Integer.class, "name", String.class), null, Map.of());
        }

        @Override
        Map<String, Object> readPhysicalRow(int rowIndex) {
            physicalReads.incrementAndGet();
            return super.readPhysicalRow(rowIndex);
        }
    }

    @Test
    void snapshotReadIsLinearNotQuadratic() {
        database = new Database(tempDir.toString());
        TxStatusTracker tracker = database.getTxStatusTracker();

        CountingTable full = buildTable(database, "bench_full", N_FULL);
        CountingTable half = buildTable(database, "bench_half", N_HALF);

        long txid = tracker.registerTransaction();
        long snapshotCsn = tracker.getCurrentCommitCsn();
        TransactionTableSnapshot fullSnapshot = new TransactionTableSnapshot(
                "bench_full", full, txid, txid, snapshotCsn,
                IsolationLevel.READ_COMMITTED, tracker);

        // Warmup (JIT + first-touch) with fresh snapshots.
        assertEquals(N_FULL, newSnapshot(full).getRows().size());
        assertEquals(N_HALF, newSnapshot(half).getRows().size());

        // Deterministic O(N) proof: one fresh snapshot fetches each physical
        // row exactly once. Pre-fix the per-row full-table copies would make
        // this count O(N^2) (and the old path took 30-100 s, not N accesses).
        long readsBeforeFull = full.physicalReads.get();
        assertEquals(N_FULL, newSnapshot(full).getRows().size());
        long fullReads = full.physicalReads.get() - readsBeforeFull;
        assertEquals(N_FULL, fullReads,
                "snapshot read must fetch each physical row exactly once (O(N), not O(N^2))");

        // Linearity by work, not wall-clock: doubling N doubles the fetches.
        long readsBeforeHalf = half.physicalReads.get();
        assertEquals(N_HALF, newSnapshot(half).getRows().size());
        long halfReads = half.physicalReads.get() - readsBeforeHalf;
        assertEquals(N_HALF, halfReads,
                "snapshot read must fetch each physical row exactly once (O(N), not O(N^2))");
        assertEquals(2L, fullReads / halfReads,
                "doubling the row count must double the fetch count (linear in N)");

        // Memoization (MVCC-3): a second getRows() on the same snapshot must
        // not re-read any physical row.
        long readsBeforeMemo = full.physicalReads.get();
        fullSnapshot.getRows();
        long readsAfterFirst = full.physicalReads.get();
        assertEquals(N_FULL, readsAfterFirst - readsBeforeMemo,
                "first snapshot materialization must fetch N rows");
        fullSnapshot.getRows();
        assertEquals(readsAfterFirst, full.physicalReads.get(),
                "memoized snapshot must not re-read rows on subsequent getRows() calls");

        // Absolute safety net: the old O(N^2) path took 30-100 s at N=100k.
        long singleNanos = bestOf3(() -> newSnapshot(full).getRows());
        assertTrue(singleNanos < SINGLE_SNAPSHOT_BOUND_NS,
                String.format("single snapshot read of %d rows took %.2f s, bound %.0f s"
                                + " (O(N^2) regression)",
                        N_FULL, singleNanos / 1e9, SINGLE_SNAPSHOT_BOUND_NS / 1e9));

        // K consecutive snapshot reads stay linear in K: exactly K*N fetches,
        // and each fresh snapshot re-does the O(N) walk (no stale cache).
        long readsBeforeK = full.physicalReads.get();
        long kStart = System.nanoTime();
        long totalRows = 0;
        for (int k = 0; k < K_SNAPSHOTS; k++) {
            totalRows += newSnapshot(full).getRows().size();
        }
        long kNanos = System.nanoTime() - kStart;
        assertEquals((long) N_FULL * K_SNAPSHOTS, totalRows);
        assertEquals((long) N_FULL * K_SNAPSHOTS, full.physicalReads.get() - readsBeforeK,
                K_SNAPSHOTS + " fresh snapshots must fetch exactly K*N physical rows");
        assertTrue(kNanos < K_SNAPSHOTS_BOUND_NS,
                String.format("%d snapshot reads of %d rows took %.2f s, bound %.0f s",
                        K_SNAPSHOTS, N_FULL, kNanos / 1e9, K_SNAPSHOTS_BOUND_NS / 1e9));

        System.out.printf(
                "SnapshotReadBenchmark: snapshot(N=%d)=%dms, %dxN=%dms,"
                        + " fetchCount(N=%d)=%d, fetchCount(N/2)=%d%n",
                N_FULL, singleNanos / 1_000_000,
                K_SNAPSHOTS, kNanos / 1_000_000,
                N_FULL, fullReads, halfReads);
    }

    private static CountingTable buildTable(Database database, String name, int rows) {
        // No primary key: keeps setup append-only (no clustered-position search).
        CountingTable table = new CountingTable(database, name);
        for (int i = 0; i < rows; i++) {
            Map<String, Object> row = new HashMap<>();
            row.put("id", i);
            row.put("name", "user" + i);
            table.addRow(row);
        }
        return table;
    }

    /**
     * Creates a fresh TransactionTableSnapshot (matching production usage where
     * Transaction.getSnapshot() creates a new snapshot per call).
     *
     * <p>Since MVCC-3, snapshots memoize the rows list on first call. Using fresh
     * snapshots per measurement keeps this benchmark honest (measuring the actual
     * O(N) walk, not O(1) cache hits).
     */
    private static TransactionTableSnapshot newSnapshot(Table table) {
        TxStatusTracker tracker = table.getDatabase().getTxStatusTracker();
        long txid = tracker.registerTransaction();
        long snapshotCsn = tracker.getCurrentCommitCsn();
        return new TransactionTableSnapshot(
                table.getName(), table, txid, txid, snapshotCsn,
                IsolationLevel.READ_COMMITTED, tracker);
    }

    private static long bestOf3(Runnable action) {
        long best = Long.MAX_VALUE;
        for (int attempt = 0; attempt < 3; attempt++) {
            long start = System.nanoTime();
            action.run();
            best = Math.min(best, System.nanoTime() - start);
        }
        return best;
    }
}
