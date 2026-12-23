package diesel.recovery;

import diesel.wal.DmlPayload;
import diesel.wal.TruncatePayload;
import diesel.wal.WALEntry;
import diesel.wal.WALManager;
import diesel.wal.WALOpcode;
import diesel.wal.WALSegment;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * ARIES undo phase: reverses every logical DML record of a transaction that
 * is still active (no COMMIT in the log), so uncommitted work becomes
 * invisible after a crash (prompt 4 #19 / R3-004 step 4/4).
 *
 * <p>Algorithm:
 * <ol>
 *   <li>Take the active set produced by {@link AnalysisPhase}.</li>
 *   <li>Scan the WAL segments in <b>reverse LSN order</b> (newest segment
 *       first, entries within a segment backwards). Unlike analysis/redo the
 *       undo pass covers the <b>whole log</b>, not just the post-checkpoint
 *       window: an active transaction's pre-checkpoint operations are just as
 *       uncommitted and must be reversed too.</li>
 *   <li>For each {@code INSERT}/{@code UPDATE}/{@code DELETE} record whose
 *       txid is in the active set, decode the {@link DmlPayload} images and
 *       deliver them to the {@link MvccUndoSink}:
 *     <ul>
 *       <li>{@code INSERT} → after-image → {@link MvccUndoSink#onInsertUndo};</li>
 *       <li>{@code UPDATE} → before + after images →
 *           {@link MvccUndoSink#onUpdateUndo};</li>
 *       <li>{@code DELETE} → before-image → {@link MvccUndoSink#onDeleteUndo}.</li>
 *     </ul>
 *   </li>
 *   <li>Everything else ({@code BEGIN}, {@code ABORT}, {@code COMMIT},
 *       {@code CHECKPOINT}, {@code PAGE_IMAGE}, DML of committed transactions,
 *       undecodable payloads) is counted as ignored — undo never fails the
 *       recovery pass.</li>
 * </ol>
 *
 * <p>Reverse delivery guarantees that chained changes to the same row unwind
 * correctly: the newest change is reversed first, so an insert-then-update
 * chain restores the inserted values and finally hides the row.
 *
 * <p><b>No CLRs.</b> Unlike classical ARIES, this phase writes no
 * Compensation Log Records: undo runs exactly once at startup, before any
 * client is accepted, so a crash cannot interrupt it halfway (documented
 * deviation, doc/wal/undo.md).
 *
 * <p>Memory stays bounded by one segment body: only the entries of the
 * current segment are materialized at a time.
 *
 * @see UndoResult
 * @see MvccUndoSink
 */
public final class UndoPhase {

    private static final Logger LOGGER = LoggerFactory.getLogger(UndoPhase.class);

    private UndoPhase() {
        // utility class
    }

    /**
     * Runs the undo phase: reverses the logical DML records of every active
     * transaction, newest first.
     *
     * @param wal          the open WAL manager
     * @param activeTxids  the active set produced by the analysis phase
     * @param sink         receiver of the logical undo operations
     * @return the undo result
     * @throws IOException if reading the WAL or the sink fails
     */
    public static UndoResult undo(WALManager wal, Set<Long> activeTxids, MvccUndoSink sink)
            throws IOException {
        Objects.requireNonNull(wal, "wal");
        Objects.requireNonNull(activeTxids, "activeTxids");
        Objects.requireNonNull(sink, "sink");

        if (activeTxids.isEmpty()) {
            // Nothing is active: the whole log can be skipped without reading it.
            return new UndoResult(0, 0, 0, 0, wal.getLastLsn());
        }

        long endLsn = wal.getLastLsn();
        Counters counts = new Counters();

        // Reverse segment order: newest segment number first.
        for (WALSegment segment : wal.getSegments().descendingMap().values()) {
            scanSegment(segment, endLsn, wal, activeTxids, sink, counts);
        }

        return new UndoResult(counts.undoneInserts, counts.undoneUpdates,
                counts.undoneDeletes, counts.undoneTruncates, counts.ignored, endLsn);
    }

    /** Scans one segment backwards, keeping exact reverse-LSN delivery order. */
    private static void scanSegment(WALSegment segment, long endLsn, WALManager wal,
                                    Set<Long> activeTxids, MvccUndoSink sink, Counters counts)
            throws IOException {
        if (segment.getFirstLsn() > endLsn && segment.getFirstLsn() != 0) {
            return; // segment created after our end-of-log snapshot
        }
        List<WALEntry> entries = wal.readAllCached(segment.getNumber());
        // Entries within a segment are LSN-ascending: walk them backwards.
        for (int i = entries.size() - 1; i >= 0; i--) {
            WALEntry entry = entries.get(i);
            long lsn = entry.getLsn();
            if (lsn > endLsn) {
                continue; // appended after the snapshot
            }
            if (!activeTxids.contains(entry.getTxid())) {
                // Committed/aborted/system transaction: scanned, no undo work.
                counts.ignored++;
                continue;
            }
            applyEntry(entry, lsn, sink, counts);
        }
    }

    /** Dispatches one active transaction's WAL entry to its undo operation. */
    private static void applyEntry(WALEntry entry, long lsn, MvccUndoSink sink, Counters counts)
            throws IOException {
        switch (entry.getOp()) {
            case INSERT -> undoInsert(entry, lsn, sink, counts);
            case UPDATE -> undoUpdate(entry, lsn, sink, counts);
            case DELETE -> undoDelete(entry, lsn, sink, counts);
            case TRUNCATE -> undoTruncate(entry, lsn, sink, counts);
            default -> {
                // BEGIN/ABORT/COMMIT/CHECKPOINT/PAGE_IMAGE: no undo work.
                counts.ignored++;
            }
        }
    }

    private static void undoInsert(WALEntry entry, long lsn, MvccUndoSink sink, Counters counts)
            throws IOException {
        if (!entry.hasAfterImage()) {
            LOGGER.warn("Skipping INSERT record without after-image at LSN " + lsn);
            counts.ignored++;
            return;
        }
        DmlPayload payload = decode(entry.getAfterImage(), lsn);
        if (payload == null) {
            counts.ignored++;
            return;
        }
        sink.onInsertUndo(entry.getTxid(), payload.getTableName(),
                payload.getRowIndex(), payload.getValues());
        counts.undoneInserts++;
    }

    private static void undoUpdate(WALEntry entry, long lsn, MvccUndoSink sink, Counters counts)
            throws IOException {
        if (!entry.hasBeforeImage() || !entry.hasAfterImage()) {
            LOGGER.warn("Skipping UPDATE record with missing image at LSN " + lsn);
            counts.ignored++;
            return;
        }
        DmlPayload before = decode(entry.getBeforeImage(), lsn);
        DmlPayload after = decode(entry.getAfterImage(), lsn);
        if (before == null || after == null) {
            counts.ignored++;
            return;
        }
        sink.onUpdateUndo(entry.getTxid(), after.getTableName(),
                after.getRowIndex(), before.getValues(), after.getValues());
        counts.undoneUpdates++;
    }

    private static void undoDelete(WALEntry entry, long lsn, MvccUndoSink sink, Counters counts)
            throws IOException {
        if (!entry.hasBeforeImage()) {
            LOGGER.warn("Skipping DELETE record without before-image at LSN " + lsn);
            counts.ignored++;
            return;
        }
        DmlPayload payload = decode(entry.getBeforeImage(), lsn);
        if (payload == null) {
            counts.ignored++;
            return;
        }
        sink.onDeleteUndo(entry.getTxid(), payload.getTableName(),
                payload.getRowIndex(), payload.getValues());
        counts.undoneDeletes++;
    }

    private static void undoTruncate(WALEntry entry, long lsn, MvccUndoSink sink, Counters counts)
            throws IOException {
        if (!entry.hasAfterImage()) {
            LOGGER.warn("Skipping TRUNCATE record without after-image at LSN " + lsn);
            counts.ignored++;
            return;
        }
        TruncatePayload payload;
        try {
            payload = TruncatePayload.deserialize(entry.getAfterImage());
        } catch (RuntimeException e) {
            LOGGER.warn("Skipping undecodable TRUNCATE payload at LSN "
                    + lsn + ": " + e.getMessage());
            counts.ignored++;
            return;
        }
        sink.onTruncateUndo(entry.getTxid(), payload.getTableName(),
                payload.getRows(), payload.getSequenceValues());
        counts.undoneTruncates++;
    }

    /** Mutable undo pass counters, threaded through the per-entry helpers. */
    private static final class Counters {
        long undoneInserts;
        long undoneUpdates;
        long undoneDeletes;
        long undoneTruncates;
        long ignored;
    }

    /**
     * Decodes a DML payload, treating a corrupt record as ignorable rather
     * than fatal (same policy as the redo phase's COMMIT payloads).
     *
     * @param data the encoded payload
     * @param lsn  the record LSN (for the warning message)
     * @return the decoded payload, or {@code null} when undecodable
     */
    private static DmlPayload decode(byte[] data, long lsn) {
        try {
            return DmlPayload.deserialize(data);
        } catch (RuntimeException e) {
            LOGGER.warn("Skipping undecodable DML payload at LSN "
                    + lsn + ": " + e.getMessage());
            return null;
        }
    }
}
