package diesel.sequence;

import java.util.concurrent.atomic.AtomicLong;

public final class SequenceCache {
    private final Sequence sequence;
    private final Runnable onRefill;
    private final AtomicLong refillCount = new AtomicLong();
    private long next;
    private long limit;
    private boolean initialized;

    public SequenceCache(Sequence sequence, Runnable onRefill) {
        this.sequence = sequence;
        this.onRefill = onRefill;
    }

    public synchronized long nextValue() {
        if (!initialized || exhausted()) {
            Sequence.Block block = sequence.reserve(sequence.getCacheSize());
            next = block.first();
            limit = block.last();
            initialized = true;
            refillCount.incrementAndGet();
            onRefill.run();
        }
        long value = next;
        next += sequence.getIncrement();
        return value;
    }

    private boolean exhausted() {
        return sequence.getIncrement() > 0 ? next > limit : next < limit;
    }

    public long getRefillCount() {
        return refillCount.get();
    }
}
