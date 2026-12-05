package diesel;

import diesel.storage.page.BufferPool;
import diesel.storage.page.Page;
import diesel.storage.page.PageId;
import diesel.storage.page.PinnedPage;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;

import static org.junit.jupiter.api.Assertions.*;

/**
 * O2 Buffer-5: eviction must take victims from a dedicated unpinned-page
 * queue instead of scanning the recency list past pinned frames.
 *
 * <p>{@code pollEvictable} is now O(1) under any pin distribution: pinned
 * pages never sit in the queue, so a pinned cluster at the recency head
 * cannot make every eviction walk them. Correctness is asserted with exact
 * hit/miss/eviction counters (load-independent); the timing gate is a
 * relative bound:
 *
 * <ul>
 *   <li>{@code evictionCostIsIndependentOfPinnedHeadSize} - after an
 *       unmeasured JIT warm-up, the same insert-and-evict loop over a pool
 *       with a 13.5k pinned head must cost no more than 3x the identical
 *       loop over a pool with zero pinned frames. The old head-scan paid
 *       ~13.5k predicate tests per eviction (~50x the baseline by
 *       complexity); the unpinned queue picks the head in O(1) in both
 *       loops (measured ~0.7-1.5x), and taking the ratio keeps the
 *       assertion immune to machine speed. Each loop is measured best-of-N
 *       over interleaved repetitions so a transient CPU burst on one loop
 *       cannot inflate the ratio.</li>
 * </ul>
 *
 * <p>Consolidates the two prompt-named classes (EvictionUnderPinnedHeadTest,
 * EvictionIsO1AmortizedTest) plus a failed-flush restore lifecycle method.
 */
@Tag("storage")
// evictionCostIsIndependentOfPinnedHeadSize is a wall-clock ratio proof.
// @Isolated serialises classes inside ONE JUnit engine, but the core profile
// forks TWO JVMs (forkCount=2), so a neighbour fork keeps burning CPU while
// this proof runs and a single burst once pushed the ratio over 3.0x
// (25ms vs 8ms = 3.125x). The measurement is therefore best-of-N over
// interleaved baseline/pinned repetitions (see the method); the 3.0x
// algorithmic bound is unchanged (AGENTS.md known-flakes: fix the criterion,
// do not relax the assertion).
@Isolated
class EvictionUnderPinnedHeadTest {

    private static final int PAGE_SIZE = 8192;

    /** Ratio bound: new code measures ~0.7-1.5x, the old head-scan pays
     *  ~13.5k predicate tests per eviction (~50x by complexity). */
    private static final double RATIO_BOUND = 3.0;

    /** Interleaved repetitions per loop for the best-of-N ratio proof. */
    private static final int REPS = 5;

    private static PageId pageId(int n) {
        return new PageId(2, 2, n);
    }

    @Test
    @Timeout(60)
    void evictionUnderPinnedHeadOnlyTakesUnpinnedVictims() throws Exception {
        int capacity = 1_000;
        int pinnedHead = 900;
        int newcomers = 100;
        try (BufferPool pool = new BufferPool(capacity, PAGE_SIZE, null, null)) {
            for (int i = 0; i < capacity; i++) {
                pool.insert(new Page(pageId(i), PAGE_SIZE)).close();
            }
            List<PinnedPage> pinned = new ArrayList<>(pinnedHead);
            for (int i = 0; i < pinnedHead; i++) {
                pinned.add(pool.pin(pageId(i)));
            }
            for (int i = 0; i < newcomers; i++) {
                pool.insert(new Page(pageId(10_000 + i), PAGE_SIZE)).close();
            }
            assertEquals(newcomers, pool.getEvictions(), "one eviction per newcomer");
            assertEquals(capacity, pool.getResidentPages(), "900 pinned originals + 100 newcomers");
            assertEquals(pinnedHead, pool.getPinnedPages());

            for (PinnedPage handle : pinned) {
                handle.close();
            }
            // 100 evictions + resident == capacity means exactly the unpinned
            // originals 900..999 left; re-pinning 0..899 must all be hits.
            for (int i = 0; i < pinnedHead; i++) {
                try (PinnedPage again = pool.pin(pageId(i))) {
                    assertNotNull(again.getPage(), "pinned-head page must survive eviction pressure");
                }
            }
            assertEquals(0, pool.getMisses(), "every pinned-head page must still be resident");
            assertEquals(2L * pinnedHead, pool.getHits(), "setup pin + survival re-pin");
        }
    }

    @Test
    @Timeout(120)
    void evictionCostIsIndependentOfPinnedHeadSize() throws Exception {
        int capacity = 15_000;
        int pinnedHead = 13_500;
        int evictions = 5_000;

        // Unmeasured warm-up: without it the first measured loop pays the JIT
        // compilation cost of the shared insert/evict path and the ratio
        // reflects compilation order, not the eviction algorithm. Warm both
        // shapes so neither measured loop starts cold.
        timeEvictLoop(2_000, 0, 500);
        timeEvictLoop(2_000, 1_800, 500);

        // Best-of-REPS over interleaved baseline/pinned runs. A neighbour
        // fork (core profile runs forkCount=2) can starve one measurement
        // window while the other runs clean; taking the minimum of each loop
        // discards those transient bursts. Sustained load slows both loops
        // equally, so the ratio stays ~1 and the 3.0x algorithmic bound still
        // catches a head-scan regression (~50x).
        long baseline = Long.MAX_VALUE;
        long pinnedHeadTime = Long.MAX_VALUE;
        for (int r = 0; r < REPS; r++) {
            baseline = Math.min(baseline, timeEvictLoop(capacity, 0, evictions));
            pinnedHeadTime = Math.min(pinnedHeadTime, timeEvictLoop(capacity, pinnedHead, evictions));
        }

        double ratio = (double) pinnedHeadTime / Math.max(baseline, 1L);
        assertTrue(ratio <= RATIO_BOUND,
                "evict loop with " + pinnedHead + " pinned frames took " + pinnedHeadTime
                        + " ms vs " + baseline + " ms baseline (ratio " + ratio
                        + "), expected <= " + RATIO_BOUND + "x (O(1) unpinned queue)");
    }

    /**
     * Fills a pool to capacity, pins its first {@code pinCount} pages, then
     * forces {@code evictions} evictions by inserting and releasing new
     * pages; returns the wall time of the eviction loop only.
     */
    private static long timeEvictLoop(int capacity, int pinCount, int evictions) throws Exception {
        try (BufferPool pool = new BufferPool(capacity, PAGE_SIZE, null, null)) {
            for (int i = 0; i < capacity; i++) {
                pool.insert(new Page(pageId(i), PAGE_SIZE)).close();
            }
            List<PinnedPage> pinned = new ArrayList<>(pinCount);
            for (int i = 0; i < pinCount; i++) {
                pinned.add(pool.pin(pageId(i)));
            }
            long start = System.nanoTime();
            for (int i = 0; i < evictions; i++) {
                pool.insert(new Page(pageId(50_000 + i), PAGE_SIZE)).close();
            }
            long elapsedNanos = System.nanoTime() - start;
            assertEquals(evictions, pool.getEvictions(), "every newcomer must evict one frame");
            for (PinnedPage handle : pinned) {
                handle.close();
            }
            return TimeUnit.NANOSECONDS.toMillis(elapsedNanos);
        }
    }

    @Test
    void restoredVictimAfterFailedFlushStaysEvictable() throws Exception {
        AtomicBoolean failNextFlush = new AtomicBoolean(true);
        List<PageId> flushed = new ArrayList<>();
        try (BufferPool pool = new BufferPool(2, PAGE_SIZE, page -> {
            if (failNextFlush.getAndSet(false)) {
                throw new IOException("injected flush failure");
            }
            flushed.add(page.getPageId());
        }, null)) {
            Page dirty = new Page(pageId(1), PAGE_SIZE);
            dirty.setDirty(true);
            pool.insert(dirty).close(); // unpinned queue: [1]
            PinnedPage pinnedB = pool.insert(new Page(pageId(2), PAGE_SIZE)); // never queued

            assertThrows(IOException.class,
                    () -> pool.insert(new Page(pageId(3), PAGE_SIZE)),
                    "injected flush failure must propagate out of the insert");
            assertEquals(2, pool.getResidentPages(), "failed flush must restore the victim frame");
            assertEquals(0, pool.getEvictions(), "a failed flush is not an eviction");
            assertEquals(List.of(), flushed, "the failing flush must not record a write");

            // The restored victim is unpinned again; without re-registering it
            // in the queue this insert would throw BufferPoolFullException.
            pool.insert(new Page(pageId(3), PAGE_SIZE)).close();
            assertEquals(1, pool.getEvictions(), "restored victim must be evictable on retry");
            assertEquals(List.of(pageId(1)), flushed, "retry flushes the restored dirty victim");
            assertEquals(2, pool.getResidentPages(), "resident: pinned page 2 + new page 3");
            pinnedB.close();
        }
    }
}
