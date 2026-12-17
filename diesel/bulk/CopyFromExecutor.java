package diesel.bulk;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/**
 * Prompt 4 #156: COPY FROM executor. Parses file or stream input using the
 * PostgreSQL-compatible delimited reader, then pumps rows into a caller-supplied
 * sink (the engine's shared INSERT path). Transactional atomicity is owned by
 * {@code Database}.
 */
public final class CopyFromExecutor {
    private CopyFromExecutor() {
    }

    @FunctionalInterface
    public interface RowSink {
        void accept(Map<String, Object> row, String location) throws IOException;
    }

    /** Loads all rows from a file and returns the number consumed. */
    public static long load(Path file, CopyOptions options, List<String> columns, RowSink sink) throws IOException {
        try (CopyDelimitedReader reader = new CopyDelimitedReader(file, options, columns)) {
            return pump(reader, sink);
        }
    }

    /** Loads all rows from a stream (libpq CopyData) and returns the number consumed. */
    public static long loadStream(BufferedReader input, String location, CopyOptions options,
                                  List<String> columns, RowSink sink) throws IOException {
        try (CopyDelimitedReader reader = new CopyDelimitedReader(input, location, options, columns)) {
            return pump(reader, sink);
        }
    }

    private static long pump(CopyDelimitedReader reader, RowSink sink) throws IOException {
        long count = 0;
        while (reader.hasNext()) {
            sink.accept(reader.next(), reader.location());
            count++;
        }
        return count;
    }
}
