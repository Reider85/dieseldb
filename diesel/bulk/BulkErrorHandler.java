package diesel.bulk;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Prompt 4 #157: per-row bad-row policy for BULK INSERT / COPY FROM.
 * {@code STOP} rethrows the row error (the caller rolls the load back);
 * {@code CONTINUE} logs a {@code file:line:column} diagnostic, skips the row
 * and keeps a report that the caller surfaces through BULK STATUS.
 */
public final class BulkErrorHandler {

    private static final Logger LOGGER = LoggerFactory.getLogger(BulkErrorHandler.class);
    private static final Pattern COLUMN = Pattern.compile(
            "(?i)\\bcolumn\\s*:?\\s+['\"]?([A-Za-z_][A-Za-z0-9_]*)");
    private static final AtomicLong LAST_SKIPPED = new AtomicLong();
    private static final AtomicReference<String> LAST_REPORT = new AtomicReference<>("");

    private final BulkLoadOptions.OnError mode;
    private final List<String> badRows = new ArrayList<>();
    private final AtomicLong skipped = new AtomicLong();

    public BulkErrorHandler(BulkLoadOptions.OnError mode) {
        this.mode = mode == null ? BulkLoadOptions.OnError.STOP : mode;
    }

    public boolean continueOnError() {
        return mode == BulkLoadOptions.OnError.CONTINUE;
    }

    /**
     * @return an exception the caller must throw in STOP mode, or {@code null}
     *         when the row was skipped in CONTINUE mode
     */
    public IOException handle(String location, RuntimeException cause) {
        String column = columnOf(cause.getMessage());
        String coordinates = withColumn(location, column);
        String message = cause.getMessage() == null ? cause.toString() : cause.getMessage();
        if (!continueOnError()) {
            return new IOException(coordinates + ": " + message, cause);
        }
        String report = coordinates + ": " + message;
        synchronized (badRows) {
            badRows.add(report);
        }
        skipped.incrementAndGet();
        LAST_SKIPPED.incrementAndGet();
        LAST_REPORT.set(report());
        LOGGER.warn("Bulk load skipped bad row {}: {}", coordinates, message);
        return null;
    }

    public long skippedCount() {
        return skipped.get();
    }

    public List<String> badRows() {
        synchronized (badRows) {
            return Collections.unmodifiableList(new ArrayList<>(badRows));
        }
    }

    /** Compact text report used by BULK STATUS and the statement result. */
    public String report() {
        List<String> rows = badRows();
        if (rows.isEmpty()) {
            return "";
        }
        StringBuilder text = new StringBuilder(rows.size() + " bad row(s):");
        for (String row : rows) {
            text.append(' ').append(row).append(';');
        }
        return text.toString();
    }

    public static long lastSkipped() {
        return LAST_SKIPPED.get();
    }

    public static String lastReport() {
        return LAST_REPORT.get();
    }

    public static void resetStats() {
        LAST_SKIPPED.set(0);
        LAST_REPORT.set("");
    }

    private static String columnOf(String message) {
        if (message == null) {
            return "-";
        }
        Matcher matcher = COLUMN.matcher(message);
        return matcher.find() ? matcher.group(1) : "-";
    }

    /** Adds a column component to a reader-provided {@code file:line} location. */
    static String withColumn(String location, String column) {
        return (location == null ? "-" : location) + ":" + column;
    }
}
