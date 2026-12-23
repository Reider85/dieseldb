package diesel.recovery;

import diesel.storage.page.PageManager;
import diesel.wal.CommitPayload;
import diesel.wal.TruncatePayload;
import diesel.wal.WALEntry;
import diesel.wal.WALManager;
import diesel.wal.WALOpcode;
import diesel.wal.WALSegment;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * ARIES redo phase: replays every WAL record with
 * {@code checkpoint.lastLSN < lsn <= lastLSN} so the database reflects the
 * committed state before undo runs (prompt 4 #18 / R3-004 step 3/4).
 *
 * <p>Algorithm:
 * <ol>
 *   <li>Determine the window: {@code startLsn = checkpoint.lastLSN + 1},
 *       {@code endLsn = wal.getLastLsn()} captured once (same snapshot rules
 *       as {@link AnalysisPhase}); no checkpoint → the whole log.</li>
 *   <li>Scan segment-by-segment ({@link WALSegment#readAll()}), so only one
 *       segment body is materialized at a time — memory stays bounded by the
 *       segment size even for multi-gigabyte WALs.</li>
 *   <li>For each record in the window:
 *     <ul>
 *       <li>{@code PAGE_IMAGE} → {@link PageManager#applyRedo(WALEntry)}: the
 *           after-image overwrites the page and stamps the page LSN. The
 *           LSN check inside {@code applyRedo} makes the pass idempotent —
 *           re-running redo on an already-redone page is a no-op;</li>
 *       <li>{@code COMMIT} with a payload → decoded as {@link CommitPayload}
 *           and handed to the optional {@link MvccRedoSink}, which restores
 *           the pending xmin/xmax version state of the committed rows (when no
 *           sink is attached the record counts as ignored);</li>
 *       <li>everything else ({@code BEGIN}, DML, {@code ABORT},
 *           {@code CHECKPOINT}, payload-less {@code COMMIT}) → no physical
 *           effect in this phase, counted as ignored.</li>
 *     </ul>
 *   </li>
 *   <li>{@link PageManager#flush()} makes every applied after-image durable
 *       before recovery proceeds to undo.</li>
 * </ol>
 *
 * <p>Consumers: crash-recovery tests directly, and {@code RecoveryManager}
 * (prompt 4 #19), which orchestrates analysis → redo → undo at startup and
 * attaches the MVCC sink.
 *
 * @see RedoResult
 * @see MvccRedoSink
 */
public final class RedoPhase {

    private static final Logger LOGGER = LoggerFactory.getLogger(RedoPhase.class);

    private RedoPhase() {
        // utility class
    }

    /**
     * Runs the redo phase using the checkpoint referenced by
     * {@code checkpoint.ptr} (or the whole log when no checkpoint exists).
     * Physical redo only — no MVCC sink is attached.
     *
     * @param wal   the open WAL manager
     * @param pages the page manager holding the pages to replay onto
     * @return the redo result
     * @throws IOException if reading the checkpoint, the WAL, or writing pages fails
     */
    public static RedoResult redo(WALManager wal, PageManager pages) throws IOException {
        Objects.requireNonNull(wal, "wal");
        return redo(wal, pages, wal.loadCheckpointRecord(), null);
    }

    /**
     * Runs the redo phase from the given checkpoint to the end of the log.
     * Physical redo only — no MVCC sink is attached.
     *
     * @param wal        the open WAL manager
     * @param pages      the page manager holding the pages to replay onto
     * @param checkpoint the checkpoint to start after, or {@code null} to
     *                   replay the whole log
     * @return the redo result
     * @throws IOException if reading the WAL or writing pages fails
     */
    public static RedoResult redo(WALManager wal, PageManager pages, CheckpointRecord checkpoint)
            throws IOException {
        return redo(wal, pages, checkpoint, null);
    }

    /**
     * Runs the redo phase with an MVCC sink attached: COMMIT records inside
     * the window are decoded and delivered to {@code mvccSink} so the
     * committed xmin/xmax version state can be restored.
     *
     * @param wal        the open WAL manager
     * @param pages      the page manager holding the pages to replay onto
     * @param checkpoint the checkpoint to start after, or {@code null} to
     *                   replay the whole log
     * @param mvccSink   receiver of replayed COMMIT payloads, or {@code null}
     *                   for physical redo only
     * @return the redo result
     * @throws IOException if reading the WAL, writing pages, or the sink fails
     */
    public static RedoResult redo(WALManager wal, PageManager pages, CheckpointRecord checkpoint,
                                  MvccRedoSink mvccSink) throws IOException {
        Objects.requireNonNull(wal, "wal");
        Objects.requireNonNull(pages, "pages");

        // Snapshot the end of the log once, exactly like the analysis phase.
        long endLsn = wal.getLastLsn();
        long startLsn = checkpoint != null ? checkpoint.getLastLSN() + 1 : 1L;

        Counters counts = new Counters();
        for (WALSegment segment : wal.getSegments().values()) {
            scanSegment(segment, startLsn, endLsn, wal, pages, mvccSink, counts);
        }

        // Redone pages must survive a crash that happens before the next flush.
        pages.flush();

        return new RedoResult(counts.applied, counts.skipped, counts.commitsReplayed,
                counts.truncatesReplayed, counts.ignored, endLsn);
    }

    /** Scans one segment's entries within the snapshot window, preserving LSN order. */
    private static void scanSegment(WALSegment segment, long startLsn, long endLsn,
                                    WALManager wal, PageManager pages,
                                    MvccRedoSink mvccSink, Counters counts) throws IOException {
        if (segment.getFirstLsn() > endLsn && segment.getFirstLsn() != 0) {
            return; // segment created after our end-of-log snapshot
        }
        List<WALEntry> entries = wal.readAllCached(segment.getNumber());
        for (WALEntry entry : entries) {
            long lsn = entry.getLsn();
            if (lsn > endLsn) {
                break;
            }
            if (lsn < startLsn) {
                continue;
            }
            applyEntry(entry, lsn, pages, mvccSink, counts);
        }
    }

    /** Folds a single in-window WAL entry into the redo counters. */
    private static void applyEntry(WALEntry entry, long lsn, PageManager pages,
                                   MvccRedoSink mvccSink, Counters counts) throws IOException {
        WALOpcode op = entry.getOp();
        if (op == WALOpcode.PAGE_IMAGE) {
            applyPageImage(entry, lsn, pages, counts);
            return;
        }
        if (mvccSink == null || !entry.hasAfterImage()) {
            counts.ignored++;
            return;
        }
        if (op == WALOpcode.COMMIT) {
            replayCommit(entry, lsn, mvccSink, counts);
        } else if (op == WALOpcode.TRUNCATE) {
            replayTruncate(entry, lsn, mvccSink, counts);
        } else {
            counts.ignored++;
        }
    }

    private static void applyPageImage(WALEntry entry, long lsn, PageManager pages,
                                       Counters counts) throws IOException {
        if (!entry.hasAfterImage()) {
            // Structurally valid record with a missing image: treat
            // as corrupt, never install a partial page.
            LOGGER.warn("Skipping PAGE_IMAGE record without after-image at LSN " + lsn);
            counts.ignored++;
            return;
        }
        if (pages.applyRedo(entry)) {
            counts.applied++;
        } else {
            counts.skipped++;
        }
    }

    private static void replayCommit(WALEntry entry, long lsn, MvccRedoSink mvccSink,
                                     Counters counts) throws IOException {
        CommitPayload payload;
        try {
            payload = CommitPayload.deserialize(entry.getAfterImage());
        } catch (RuntimeException e) {
            // Legacy or corrupt payload: physical redo must not fail.
            LOGGER.warn("Skipping undecodable COMMIT payload at LSN "
                    + lsn + ": " + e.getMessage());
            counts.ignored++;
            return;
        }
        mvccSink.onCommit(payload);
        counts.commitsReplayed++;
    }

    private static void replayTruncate(WALEntry entry, long lsn, MvccRedoSink mvccSink,
                                       Counters counts) throws IOException {
        TruncatePayload payload;
        try {
            payload = TruncatePayload.deserialize(entry.getAfterImage());
        } catch (RuntimeException e) {
            LOGGER.warn("Skipping undecodable TRUNCATE payload at LSN "
                    + lsn + ": " + e.getMessage());
            counts.ignored++;
            return;
        }
        mvccSink.onTruncateRedo(payload.getTableName());
        counts.truncatesReplayed++;
    }

    /** Mutable redo pass counters, threaded through the per-entry helpers. */
    private static final class Counters {
        long applied;
        long skipped;
        long commitsReplayed;
        long truncatesReplayed;
        long ignored;
    }
}
