package diesel.bulk;

import java.io.IOException;
import java.util.Map;

/**
 * Prompt 4 #155: a forward-only, streaming source of raw bulk rows.
 * Implementations must not buffer the whole file; only the current logical
 * row is held in memory.
 */
public interface BulkFileReader extends AutoCloseable {

    /** Returns {@code true} when another row is available. */
    boolean hasNext() throws IOException;

    /**
     * Returns the next raw row, keyed by source column/field name. Values are
     * raw strings for delimited files and native Java values for JSONL/AVRO;
     * {@code BulkLoader} converts them to the table's column types.
     */
    Map<String, Object> next() throws IOException;

    /** Coordinates for diagnostics, for example {@code data.csv:12}. */
    String location();

    @Override
    void close() throws IOException;
}
