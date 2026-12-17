package diesel.bulk;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Prompt 4 #157: commits a bulk load in fixed-size batches. The commit action
 * is supplied by {@code Database} so this class has no transaction knowledge:
 * it only counts successful rows and invokes the action at each boundary.
 * A zero batch size disables batching entirely (one statement-level commit).
 */
public final class BulkBatchCommitter {

    @FunctionalInterface
    public interface CommitAction {
        void commit();
    }

    private static final AtomicLong LAST_COMMITS = new AtomicLong();

    private final int batchSize;
    private final CommitAction action;
    private long pending;
    private long commits;

    public BulkBatchCommitter(int batchSize, CommitAction action) {
        this.batchSize = batchSize > 0 ? batchSize : 0;
        this.action = action;
    }

    public boolean enabled() {
        return batchSize > 0 && action != null;
    }

    /** Rows inserted since the last batch commit. */
    public long pendingRows() {
        return pending;
    }

    public long commits() {
        return commits;
    }

    /** Called once per successfully inserted row. */
    public void rowLoaded() {
        if (!enabled()) {
            return;
        }
        pending++;
        if (pending >= batchSize) {
            commitBatch();
        }
    }

    /** Commits the current batch; the caller starts the next transaction. */
    public void commitBatch() {
        if (!enabled()) {
            return;
        }
        action.commit();
        pending = 0;
        commits++;
        LAST_COMMITS.incrementAndGet();
    }

    /** Counts a commit performed outside the batch loop (the trailing batch). */
    public void noteCommit() {
        commits++;
        LAST_COMMITS.incrementAndGet();
    }

    public static long lastCommitCount() {
        return LAST_COMMITS.get();
    }

    public static void resetStats() {
        LAST_COMMITS.set(0);
    }
}
