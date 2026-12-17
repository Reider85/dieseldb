package diesel;

import diesel.bulk.AvroBulkReader;
import diesel.bulk.BulkFileReader;
import diesel.bulk.CopyFromExecutor;
import diesel.bulk.CsvBulkReader;
import diesel.bulk.JsonlBulkReader;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Prompt 4 #155: streams rows from a bulk file into a table. The file is never
 * materialised: one logical row is converted and inserted at a time, while the
 * storage backend's index rebuild is deferred to a single pass at the end.
 * Transactional rollback is owned by the caller so a failed file leaves no
 * partially inserted rows.
 */
final class BulkLoader {
    private BulkLoader() {
    }

    /** Loads all rows and returns the number inserted. */
    static long load(Table table, Path file, String format, AtomicLong inserted) throws IOException {
        long start = table.getLiveRowCount();
        try (BulkFileReader reader = open(file, format)) {
            table.beginBulkUpdate();
            try {
                while (reader.hasNext()) {
                    Map<String, Object> raw = reader.next();
                    try {
                        InsertQuery.insertRow(table, InsertQuery.buildRowFromMap(table, raw));
                        inserted.incrementAndGet();
                    } catch (RuntimeException e) {
                        throw new IOException(reader.location() + ": " + e.getMessage(), e);
                    }
                }
            } finally {
                table.endBulkUpdate();
            }
        }
        return table.getLiveRowCount() - start;
    }

    /**
     * Shared INSERT sink used by COPY FROM: every row goes through exactly the
     * same conversion, validation, trigger, MVCC and WAL path as BULK INSERT.
     */
    static CopyFromExecutor.RowSink insertSink(Table table, AtomicLong inserted) {
        return (raw, location) -> {
            try {
                InsertQuery.insertRow(table, InsertQuery.buildRowFromMap(table, raw));
                inserted.incrementAndGet();
            } catch (RuntimeException e) {
                throw new IOException(location + ": " + e.getMessage(), e);
            }
        };
    }

    private static BulkFileReader open(Path file, String format) throws IOException {
        return switch (format) {
            case "csv" -> new CsvBulkReader(file, ',');
            case "tsv" -> new CsvBulkReader(file, '\t');
            case "jsonl" -> new JsonlBulkReader(file);
            case "avro" -> new AvroBulkReader(file);
            default -> throw new IOException("Unsupported BULK INSERT format: " + format);
        };
    }
}
