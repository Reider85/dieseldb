package diesel.bulk;

import diesel.ConfigLoader;

import java.util.Locale;

/**
 * Prompt 4 #157: options shared by {@code BULK INSERT} and {@code COPY FROM}
 * that control batching, bad-row handling, index maintenance and progress.
 * Immutable; every {@code withX} returns a new instance so a parsed statement
 * never mutates the defaults.
 */
public final class BulkLoadOptions {

    public enum OnError { STOP, CONTINUE }

    private final int batchSize;
    private final OnError onError;
    private final boolean disableIndexes;
    private final boolean progress;

    public BulkLoadOptions(int batchSize, OnError onError, boolean disableIndexes, boolean progress) {
        this.batchSize = batchSize;
        this.onError = onError;
        this.disableIndexes = disableIndexes;
        this.progress = progress;
    }

    /** Builds options from config (sysprop &gt; properties file &gt; default). */
    public static BulkLoadOptions defaults() {
        return new BulkLoadOptions(ConfigLoader.getBulkBatchSize(),
                ConfigLoader.getBulkOnError(),
                ConfigLoader.getBulkDisableIndexes(),
                ConfigLoader.getBulkProgressEnabled());
    }

    public int batchSize() {
        return batchSize;
    }

    public OnError onError() {
        return onError;
    }

    public boolean disableIndexes() {
        return disableIndexes;
    }

    public boolean progress() {
        return progress;
    }

    public BulkLoadOptions withBatchSize(int value) {
        return new BulkLoadOptions(value, onError, disableIndexes, progress);
    }

    public BulkLoadOptions withOnError(OnError value) {
        return new BulkLoadOptions(batchSize, value, disableIndexes, progress);
    }

    public BulkLoadOptions withDisableIndexes(boolean value) {
        return new BulkLoadOptions(batchSize, onError, value, progress);
    }

    public BulkLoadOptions withProgress(boolean value) {
        return new BulkLoadOptions(batchSize, onError, disableIndexes, value);
    }

    public static OnError parseOnError(String value) {
        String normalized = value.trim().toUpperCase(Locale.ROOT);
        return switch (normalized) {
            case "STOP", "ABORT" -> OnError.STOP;
            case "CONTINUE", "SKIP" -> OnError.CONTINUE;
            default -> throw new IllegalArgumentException("Invalid ON ERROR value: " + value
                    + " (expected stop or continue)");
        };
    }

    @Override
    public String toString() {
        return "BATCH SIZE " + batchSize + ", ON ERROR " + onError.name().toLowerCase(Locale.ROOT)
                + ", DISABLE INDEXES " + disableIndexes + ", PROGRESS " + progress;
    }
}
