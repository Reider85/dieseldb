package diesel.bulk;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

/**
 * Prompt 4 #157: progress reporting for bulk loads. Reports row counts and a
 * percentage to an optional listener and publishes the last snapshot for the
 * {@code BULK STATUS} SQL statement and {@code GET /api/bulk/status}.
 */
public final class BulkProgressReporter {

    /** Immutable progress snapshot exposed to listeners, SQL and HTTP. */
    public static final class Snapshot {
        public final String state;
        public final long rowsTotal;
        public final long rowsLoaded;
        public final long rowsSkipped;
        public final int percent;
        public final String lastError;

        public Snapshot(String state, long rowsTotal, long rowsLoaded, long rowsSkipped,
                         int percent, String lastError) {
            this.state = state;
            this.rowsTotal = rowsTotal;
            this.rowsLoaded = rowsLoaded;
            this.rowsSkipped = rowsSkipped;
            this.percent = percent;
            this.lastError = lastError;
        }
    }

    @FunctionalInterface
    public interface Listener {
        void onProgress(Snapshot snapshot);
    }

    private static final Snapshot IDLE = new Snapshot("IDLE", 0, 0, 0, -1, null);
    private static final AtomicReference<Snapshot> LAST = new AtomicReference<>(IDLE);

    private final long total;
    private final Listener listener;
    private final AtomicLong loaded = new AtomicLong();
    private final AtomicLong skipped = new AtomicLong();
    private volatile String state = "RUNNING";
    private volatile String lastError;
    private volatile int lastPercent = -1;

    public BulkProgressReporter(long total, Listener listener) {
        this.total = total;
        this.listener = listener;
        publish();
    }

    public void rowLoaded() {
        long count = loaded.incrementAndGet();
        maybePublish(count);
    }

    public void rowSkipped() {
        skipped.incrementAndGet();
        maybePublish(loaded.get());
    }

    public void finish() {
        state = "COMPLETED";
        lastPercent = 100;
        publish();
    }

    public void fail(String message) {
        state = "FAILED";
        lastError = message;
        publish();
    }

    public Snapshot snapshot() {
        int percent = total > 0 ? (int) Math.min(100, Math.round(100.0 * loaded.get() / total)) : -1;
        return new Snapshot(state, total, loaded.get(), skipped.get(), percent, lastError);
    }

    public static Snapshot last() {
        return LAST.get();
    }

    public static void reset() {
        LAST.set(IDLE);
    }

    private void maybePublish(long count) {
        int percent = total > 0 ? (int) Math.min(100, Math.round(100.0 * count / total)) : -1;
        if (percent != lastPercent || (count % 100) == 0) {
            lastPercent = percent;
            publish();
        }
    }

    private void publish() {
        Snapshot snapshot = snapshot();
        LAST.set(snapshot);
        if (listener != null) {
            listener.onProgress(snapshot);
        }
    }

    /** Counts input rows so a percentage can be reported; only called when enabled. */
    public static long countRows(Path file, boolean header) throws IOException {
        if (file == null) {
            return -1;
        }
        String name = file.getFileName().toString().toLowerCase(Locale.ROOT);
        if (name.endsWith(".avro")) {
            try (AvroBulkReader reader = new AvroBulkReader(file)) {
                long count = 0;
                while (reader.hasNext()) {
                    reader.next();
                    count++;
                }
                return count;
            }
        }
        try (Stream<String> lines = Files.lines(file, StandardCharsets.UTF_8)) {
            long count = lines.filter(line -> !line.isEmpty()).count();
            return count - (header && count > 0 ? 1 : 0);
        }
    }
}
