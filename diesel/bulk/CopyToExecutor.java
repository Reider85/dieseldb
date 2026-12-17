package diesel.bulk;

import diesel.storage.AtomicFileWriter;
import diesel.Table;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * Prompt 4 #156: COPY TO executor. Streams the table's MVCC-visible rows to a
 * file (via an atomic temp-file writer) or to a line consumer (libpq CopyData).
 */
public final class CopyToExecutor {
    private CopyToExecutor() {
    }

    /** Exports visible rows to a file and returns the number written. */
    public static long export(Table table, Path file, CopyOptions options) throws IOException {
        try (AtomicFileWriter atomic = AtomicFileWriter.openText(file);
             CopyDelimitedWriter writer = new CopyDelimitedWriter(atomic.bufferedWriter(), options)) {
            if (options.header()) {
                writer.writeHeader(table.getColumns());
            }
            long count;
            try {
                count = writeRows(table, options, writer::writeRow);
            } catch (UncheckedIOException e) {
                throw e.getCause();
            }
            writer.flush();
            atomic.commit();
            return count;
        }
    }

    /**
     * Exports visible rows as formatted lines (without terminator) to the given
     * consumer, for streaming as libpq CopyData messages.
     */
    public static long exportStream(Table table, CopyOptions options, Consumer<String> lines) throws IOException {
        List<String> columns = table.getColumns();
        if (options.header()) {
            lines.accept(CopyDelimitedWriter.formatRow(List.copyOf(columns), options));
        }
        try {
            return writeRows(table, options, values -> lines.accept(CopyDelimitedWriter.formatRow(values, options)));
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
    }

    @FunctionalInterface
    private interface RowWriter {
        void write(List<Object> values) throws IOException;
    }

    private static long writeRows(Table table, CopyOptions options, RowWriter writer) throws IOException {
        List<String> columns = table.getColumns();
        long[] count = {0};
        table.withReadLock(() -> {
            try {
                for (int i = 0; i < table.getRawRowCount(); i++) {
                    if (!table.isRowVisibleToReader(i)) {
                        continue;
                    }
                    Map<String, Object> row = table.getVisibleRowForReader(i);
                    List<Object> values = new ArrayList<>(columns.size());
                    for (String column : columns) {
                        values.add(row.get(column));
                    }
                    writer.write(values);
                    count[0]++;
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
        return count[0];
    }
}
