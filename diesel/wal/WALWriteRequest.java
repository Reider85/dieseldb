package diesel.wal;

import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * Write request for WAL entries (prompt4.md step 13, R3-003 step 3/5).
 *
 * <p>Package-private: used by WALQueue and WALWriter.
 */
public record WALWriteRequest(
    long txid,
    WALOpcode op,
    byte[] before,
    byte[] after,
    CompletableFuture<WALEntry> future,
    long enqueueNanos,
    boolean isFlushBarrier
) {

    /**
     * Creates a regular WAL write request.
     */
    public WALWriteRequest(long txid, WALOpcode op, byte[] before, byte[] after, 
                         CompletableFuture<WALEntry> future, long enqueueNanos) {
        this(txid, op, before, after, future, enqueueNanos, false);
    }

    /**
     * Creates a flush barrier request.
     */
    @SuppressWarnings("unchecked")
    public static WALWriteRequest createFlushBarrier(CompletableFuture<Void> future) {
        return new WALWriteRequest(0, null, null, null, 
            (CompletableFuture<WALEntry>) (CompletableFuture<?>) future, 0, true);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof WALWriteRequest other
                && txid == other.txid
                && enqueueNanos == other.enqueueNanos
                && isFlushBarrier == other.isFlushBarrier
                && op == other.op
                && Arrays.equals(before, other.before)
                && Arrays.equals(after, other.after)
                && Objects.equals(future, other.future);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(txid, op, future, enqueueNanos, isFlushBarrier);
        result = 31 * result + Arrays.hashCode(before);
        result = 31 * result + Arrays.hashCode(after);
        return result;
    }

    @Override
    public String toString() {
        return "WALWriteRequest[txid=" + txid
                + ", op=" + op
                + ", before=" + Arrays.toString(before)
                + ", after=" + Arrays.toString(after)
                + ", future=" + future
                + ", enqueueNanos=" + enqueueNanos
                + ", isFlushBarrier=" + isFlushBarrier + "]";
    }
}