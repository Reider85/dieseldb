package diesel;

import diesel.storage.page.Page;
import diesel.storage.page.PageId;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;

import static org.junit.jupiter.api.Assertions.*;

/**
 * o2 Buffer-8: a full-page tuple iteration (the CatalogTable read pattern:
 * loop {@code 0..slotCount}, skip null tuples) touches only live slots after
 * the Buffer-6/7 fixes - slotCount tracks the high-water mark of concurrent
 * live tuples and defrag compacts the directory down to the live count, so
 * the scan costs O(live), not O(historical inserts).
 *
 * <p>The O(live) property is proven deterministically by counting the slots a
 * scan visits: a churned-then-compacted page visits exactly {@link #LIVE}
 * slots - the same as a fresh live-only page - while the uncompacted page
 * visits all {@link #HISTORICAL_INSERTS} slots. Following the 3.6.18
 * SnapshotReadBenchmarkTest de-flake, the old churned/fresh wall-clock ratio
 * was removed: both scans take ~1 ms, so millisecond truncation plus one
 * scheduler pause made the 3x bound noise-dominated on shared CI runners
 * (CI run 49361252846, nightly-storage-csv). Only a generous absolute bound
 * remains as a safety net for a genuine O(historical) regression.
 */
@Tag("storage")
@Isolated
class FullPageScanIsOLiveTest {

    private static final int PAGE_SIZE = 65536;
    private static final int HISTORICAL_INSERTS = 3_000;
    private static final int LIVE = 100;
    private static final int ITERATIONS = 5_000;
    private static final long ABSOLUTE_BOUND_MILLIS = 2_000;

    private static byte[] uniqueBytes(int size, int seed) {
        byte[] bytes = new byte[size];
        for (int i = 0; i < size; i++) {
            bytes[i] = (byte) ((seed + i) % 256);
        }
        return bytes;
    }

    /** CatalogTable.readCatalogBytes scan pattern: iterate every slot, count non-null tuples. */
    private static int scanLiveTuples(Page page) {
        return scanLiveTuples(page, null);
    }

    /** Same scan, counting slot visits so the O(live) work is provable without wall-clock noise. */
    private static int scanLiveTuples(Page page, AtomicInteger slotVisits) {
        int found = 0;
        for (int slot = 0; slot < page.getSlotCount(); slot++) {
            if (slotVisits != null) {
                slotVisits.incrementAndGet();
            }
            if (page.get(slot) != null) {
                found++;
            }
        }
        return found;
    }

    /** Page with HISTORICAL_INSERTS slots, only the last LIVE tuples alive. */
    private static Page churnedPage(PageId id) {
        Page page = new Page(id, PAGE_SIZE);
        for (int i = 0; i < HISTORICAL_INSERTS; i++) {
            page.insert(uniqueBytes(8, i));
        }
        for (int i = 0; i < HISTORICAL_INSERTS - LIVE; i++) {
            page.delete(i);
        }
        return page;
    }

    /** Churned page compacted by one defrag: slot directory holds only the live tuples. */
    private static Page churnedCompactedPage() {
        Page page = churnedPage(new PageId(10, 10, 1));
        page.defrag();
        assertEquals(LIVE, page.getSlotCount());
        return page;
    }

    /** Fresh page holding exactly LIVE tuples - the O(L) reference cost. */
    private static Page freshLivePage() {
        Page page = new Page(new PageId(10, 10, 2), PAGE_SIZE);
        for (int i = 0; i < LIVE; i++) {
            page.insert(uniqueBytes(8, i));
        }
        return page;
    }

    @Test
    @Timeout(60)
    void scanTouchesOnlyLiveSlots() {
        // Compacted page: the directory IS the live set - scan iterates exactly
        // slotCount == LIVE slots and every one of them is non-null.
        Page compacted = churnedCompactedPage();
        assertEquals(LIVE, compacted.getLiveCount());
        assertEquals(LIVE, scanLiveTuples(compacted),
                "compacted page scan must find exactly the live tuples, no nulls in the directory");

        // Churned (not yet defragged) page: the scan walks the high-water
        // directory but still finds exactly the live tuples, skipping tombstones.
        Page churned = churnedPage(new PageId(10, 10, 3));
        assertEquals(HISTORICAL_INSERTS, churned.getSlotCount(),
                "without defrag the directory keeps the high-water mark (o2 Buffer-7 bound)");
        assertEquals(LIVE, churned.getLiveCount(), "live count tracks the surviving tuples");
        assertEquals(LIVE, scanLiveTuples(churned),
                "tombstone-skipping scan must find exactly the live tuples");
    }

    @Test
    @Timeout(60)
    void scanCostTracksLiveCount() {
        Page churned = churnedCompactedPage();
        Page fresh = freshLivePage();
        assertEquals(fresh.getSlotCount(), churned.getSlotCount(),
                "after compaction both pages have identical directory sizes");

        // Deterministic O(live) proof: count the slots the scan actually visits.
        AtomicInteger compactedVisits = new AtomicInteger();
        AtomicInteger freshVisits = new AtomicInteger();
        assertEquals(LIVE, scanLiveTuples(churned, compactedVisits));
        assertEquals(LIVE, scanLiveTuples(fresh, freshVisits));
        assertEquals(freshVisits.get(), compactedVisits.get(),
                "after compaction a churned page scans exactly as many slots as a fresh live-only page");

        Page uncompacted = churnedPage(new PageId(10, 10, 3));
        AtomicInteger uncompactedVisits = new AtomicInteger();
        assertEquals(LIVE, scanLiveTuples(uncompacted, uncompactedVisits));
        assertEquals(HISTORICAL_INSERTS, uncompactedVisits.get(),
                "without defrag a full scan walks the historical high-water directory");

        // Unmeasured warm-up on the compacted page: pays JIT compilation of the
        // scan path before the absolute safety-net measurement.
        timeScanLoopMillis(churned);
        long churnedMillis = timeScanLoopMillis(churned);

        assertTrue(churnedMillis < ABSOLUTE_BOUND_MILLIS,
                ITERATIONS + " full scans of a compacted " + HISTORICAL_INSERTS + "-slot page took "
                        + churnedMillis + " ms, expected < " + ABSOLUTE_BOUND_MILLIS
                        + " ms (slot directory compacted to " + LIVE + " live slots)");
    }

    /** Best-of-3 wall time of ITERATIONS full scans; setup stays outside the timed window. */
    private static long timeScanLoopMillis(Page page) {
        long best = Long.MAX_VALUE;
        for (int attempt = 0; attempt < 3; attempt++) {
            long start = System.nanoTime();
            int foundSum = 0;
            for (int i = 0; i < ITERATIONS; i++) {
                foundSum += scanLiveTuples(page);
            }
            best = Math.min(best, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
            assertEquals((long) LIVE * ITERATIONS, foundSum,
                    "every scan pass must see the same live tuples");
        }
        return best;
    }
}
