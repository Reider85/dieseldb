package diesel.bulk;

import diesel.ConfigLoader;

import java.util.Locale;

/**
 * Prompt 4 #157: options shared by {@code BULK INSERT} and {@code COPY FROM}
 * that control batching, bad-row handling, index maintenance and progress.
 * Immutable; every {@code withX} returns a new instance so a parsed statement
 * never mutates the defaults.
 */
public record BulkLoadOptions(int batchSize, OnError onError, boolean disableIndexes, boolean progress) {

    public enum OnError { STOP, CONTINUE }
    /** Builds options from config (sysprop &gt; properties file &gt; default). */
    public static BulkLoadOptions defaults() {
        return new BulkLoadOptions(ConfigLoader.getBulkBatchSize(),
                ConfigLoader.getBulkOnError(),
                ConfigLoader.getBulkDisableIndexes(),
                ConfigLoader.getBulkProgressEnabled());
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
