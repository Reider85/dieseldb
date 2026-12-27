package diesel.wal;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.*;

/**
 * O2 WAL-5 verification test: WALManager.readAll() returns entries that are
 * already LSN-ascending due to TreeMap segment order and strictly increasing
 * LSNs within segments. The previous O(N log N) sort was redundant.
 */
@Tag("storage")
@Tag("smoke")
class WALReadAllIsAlreadySortedTest {

    @TempDir
    Path tempDir;

    /**
     * Creates a WAL with the given number of segments, each holding the given
     * number of entries (appended via appendBatch to ensure rotation).
     */
    private WALManager buildWal(int segmentCount, int entriesPerSegment) throws Exception {
        Path walDir = tempDir.resolve("wal");
        Files.createDirectories(walDir);
        WALConfig config = WALConfig.of(walDir, WALConfig.MIN_SEGMENT_SIZE_BYTES);
        WALManager manager = new WALManager(config);

        for (int s = 0; s < segmentCount; s++) {
            List<WALEntry> batch = new ArrayList<>(entriesPerSegment);
            for (int i = 0; i < entriesPerSegment; i++) {
                long lsn = (long) s * entriesPerSegment + i + 1;
                batch.add(new WALEntry(lsn, 1L, WALOpcode.INSERT, null, ("data-" + lsn).getBytes()));
            }
            manager.appendBatch(batch);
            if (s < segmentCount - 1) {
                manager.forceRotate();
            }
        }
        return manager;
    }

    @Test
    void readAllIsStrictlyAscendingAcrossSegments() throws Exception {
        WALManager manager = buildWal(10, 100);
        try {
            List<WALEntry> all = manager.readAll();
            assertEquals(1000, all.size(), "10 segments × 100 entries = 1000 total");

            // Verify strictly ascending LSNs and correct payloads
            for (int i = 0; i < all.size(); i++) {
                long expectedLsn = i + 1L;
                WALEntry entry = all.get(i);
                assertEquals(expectedLsn, entry.getLsn(), "Entry " + i + " LSN");
                assertArrayEquals(("data-" + expectedLsn).getBytes(), entry.getAfterImage(),
                        "Entry " + i + " payload");
            }
        } finally {
            manager.close();
        }
    }

    @Test
    void readAllEmptyWalReturnsEmptyList() throws Exception {
        Path walDir = tempDir.resolve("empty-wal");
        Files.createDirectories(walDir);
        WALConfig config = WALConfig.of(walDir, WALConfig.MIN_SEGMENT_SIZE_BYTES);
        WALManager manager = new WALManager(config);
        try {
            List<WALEntry> all = manager.readAll();
            assertTrue(all.isEmpty(), "Empty WAL should return empty list");
        } finally {
            manager.close();
        }
    }

    @Test
    void readAllStaysSortedAfterRestart() throws Exception {
        WALManager manager = buildWal(5, 50);
        List<WALEntry> original;
        long lastLsn;

        // Read all before close
        original = manager.readAll();
        assertEquals(250, original.size(), "5 segments × 50 entries");
        lastLsn = manager.getLastLsn();

        // Close and reopen to exercise discoverExistingSegments
        manager.close();

        WALConfig config = WALConfig.of(tempDir.resolve("wal"), WALConfig.MIN_SEGMENT_SIZE_BYTES);
        WALManager reopenedManager = new WALManager(config);
        try {
            List<WALEntry> reopened = reopenedManager.readAll();
            assertEquals(original.size(), reopened.size(), "Same number of entries after reopen");
            assertEquals(lastLsn, reopenedManager.getLastLsn(), "Last LSN preserved");

            // Verify order is preserved
            for (int i = 0; i < original.size(); i++) {
                assertEquals(original.get(i).getLsn(), reopened.get(i).getLsn(),
                        "Entry " + i + " LSN matches after reopen");
                assertArrayEquals(original.get(i).getAfterImage(), reopened.get(i).getAfterImage(),
                        "Entry " + i + " payload matches after reopen");
            }
        } finally {
            reopenedManager.close();
        }
    }

    /** Old path simulation: read every segment, concatenate, then sort by LSN. */
    private static List<WALEntry> readOldPath(WALManager manager) throws IOException {
        List<WALEntry> allEntries = new ArrayList<>();
        for (WALSegment segment : manager.getSegments().values()) {
            List<WALEntry> entries = segment.readAll();
            allEntries.addAll(entries);
        }
        allEntries.sort((e1, e2) -> Long.compare(e1.getLsn(), e2.getLsn()));
        return allEntries;
    }

    private static long timeNewPath(WALManager manager) throws IOException {
        long start = System.nanoTime();
        manager.readAll();
        return System.nanoTime() - start;
    }

    private static long timeOldPath(WALManager manager) throws IOException {
        long start = System.nanoTime();
        readOldPath(manager);
        return System.nanoTime() - start;
    }

    /**
     * Runs {@code rounds} rounds of {@code iterations} paired measurements and
     * returns the best (fastest) per-round median for the new path and the old
     * path: {@code [newMedian, oldMedian]}. {@code newFirst} selects which path
     * is measured first inside each pair.
     */
    private static double[] measureBothPaths(WALManager manager, boolean newFirst,
                                             int rounds, int iterations) throws IOException {
        double bestNewMedian = Double.MAX_VALUE;
        double bestOldMedian = Double.MAX_VALUE;
        for (int round = 0; round < rounds; round++) {
            long[] newTimes = new long[iterations];
            long[] oldTimes = new long[iterations];
            for (int i = 0; i < iterations; i++) {
                if (newFirst) {
                    newTimes[i] = timeNewPath(manager);
                    oldTimes[i] = timeOldPath(manager);
                } else {
                    oldTimes[i] = timeOldPath(manager);
                    newTimes[i] = timeNewPath(manager);
                }
            }
            Arrays.sort(newTimes);
            Arrays.sort(oldTimes);
            bestNewMedian = Math.min(bestNewMedian, newTimes[iterations / 2]);
            bestOldMedian = Math.min(bestOldMedian, oldTimes[iterations / 2]);
        }
        return new double[] {bestNewMedian, bestOldMedian};
    }

    // Quarantined microbenchmark (two strikes: flaked after the 3.2.99 best-of-median
    // fix, red again under -P all load at 594us vs 434us*1.1). Dedicated nightly
    // step via profile 'flaky' (fresh JVM, one test class).
    @Tag("flaky")
    @EnabledIfSystemProperty(named = "diesel.runFlaky", matches = "true")
    @Test
    void readAllIsAtLeastAsFastAsTheOldSortPath() throws Exception {
        WALManager manager = buildWal(10, 100);
        try {
            // Warm up both paths equally (JIT, lazy caches, OS file cache)
            for (int i = 0; i < 5; i++) {
                manager.readAll();
                readOldPath(manager);
            }

            // Both measurement orders: the path measured first inside a pair pays
            // the colder cache/allocator/JIT state, so measuring new->old only
            // structurally penalises the new path (nightly red on windows-2022
            // 23-ea, 2026-12-24/25: new ~183us vs old ~114us in a warm shared
            // JVM, while an isolated run measured ratio ~1.0). Running new->old
            // and old->new and taking the geometric mean of the two ratios
            // cancels a symmetric multiplicative order penalty:
            // sqrt((k*N/O) * (N/(k*O))) = N/O.
            int rounds = 5;
            int iterationsPerRound = 20;
            double[] newFirst = measureBothPaths(manager, true, rounds, iterationsPerRound);
            double[] oldFirst = measureBothPaths(manager, false, rounds, iterationsPerRound);
            double ratioNewFirst = newFirst[0] / newFirst[1];
            double ratioOldFirst = oldFirst[0] / oldFirst[1];
            double ratio = Math.sqrt(ratioNewFirst * ratioOldFirst);

            System.out.printf(Locale.ROOT,
                    "WAL-5 benchmark: new->old new=%.1f ns old=%.1f ns (ratio=%.2f); "
                            + "old->new new=%.1f ns old=%.1f ns (ratio=%.2f); geometric ratio=%.2f%n",
                    newFirst[0], newFirst[1], ratioNewFirst,
                    oldFirst[0], oldFirst[1], ratioOldFirst, ratio);

            // Assert new path is not slower than old path. The 1.5x slack
            // absorbs scheduler/JIT noise on shared runners; a real regression
            // (the redundant sort cost) would push the ratio well past it.
            assertTrue(ratio <= 1.5,
                    String.format(Locale.ROOT,
                            "New path ratio should be <= 1.5 but was %.2f "
                                    + "(new->old %.1f/%.1f ns, old->new %.1f/%.1f ns)",
                            ratio, newFirst[0], newFirst[1], oldFirst[0], oldFirst[1]));
        } finally {
            manager.close();
        }
    }
}
