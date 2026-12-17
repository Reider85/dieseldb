package diesel;

import diesel.bulk.AvroBulkReader;
import diesel.bulk.BulkFileReader;
import diesel.bulk.CopyFromExecutor;
import diesel.bulk.CsvBulkReader;
import diesel.bulk.JsonlBulkReader;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;

/**
 * Prompt 4 #155/#157: streams rows from a bulk file into a table. The file is
 * never materialised: one logical row is converted and inserted at a time.
 * Prompt #157 adds per-row batching, bad-row handling, progress reporting and
 * an optional deferred index rebuild; all of them live in the load context
 * owned by {@code Database}.
 */
final class BulkLoader {
    private BulkLoader() {
    }

    /** Loads all rows and returns the net number of rows added. */
    static long load(Table table, Path file, String format, Database.BulkLoadContext context) throws IOException {
        long start = table.getLiveRowCount();
        boolean deferIndexes = context.options.disableIndexes();
        try (BulkFileReader reader = open(file, format)) {
            if (deferIndexes) {
                table.beginBulkUpdate();
            }
            try {
                while (reader.hasNext()) {
                    Map<String, Object> raw = reader.next();
                    try {
                        InsertQuery.insertRow(table, InsertQuery.buildRowFromMap(table, raw));
                        context.rowInserted();
                    } catch (RuntimeException e) {
                        handleRowError(context, reader.location(), e);
                    }
                }
            } finally {
                if (deferIndexes) {
                    table.endBulkUpdate();
                }
            }
        }
        return table.getLiveRowCount() - start;
    }

    /**
     * Shared INSERT sink used by COPY FROM: every row goes through exactly the
     * same conversion, validation, trigger, MVCC and WAL path as BULK INSERT.
     */
    static CopyFromExecutor.RowSink insertSink(Table table, Database.BulkLoadContext context) {
        return (raw, location) -> {
            try {
                InsertQuery.insertRow(table, InsertQuery.buildRowFromMap(table, raw));
                context.rowInserted();
            } catch (RuntimeException e) {
                handleRowError(context, location, e);
            }
        };
    }

    private static void handleRowError(Database.BulkLoadContext context, String location,
                                       RuntimeException cause) throws IOException {
        IOException failure = context.errors.handle(location, cause);
        if (failure != null) {
            throw failure;
        }
        context.rowSkipped();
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
