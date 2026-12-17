package diesel;

import diesel.bulk.BulkLoadOptions;

import java.nio.file.Path;
import java.util.Locale;

/**
 * Prompt 4 #155: a {@code BULK INSERT [INTO] table FROM 'file'} statement.
 * Execution is handled by {@code Database} because it needs the transaction
 * context and the table registry; this class only carries the parsed table
 * name, source file and the format inferred from the file extension.
 */
class BulkInsertQuery implements Query<String> {
    private final String tableName;
    private final String filePath;
    private final String format;
    private final BulkLoadOptions options;

    BulkInsertQuery(String tableName, String filePath) {
        this(tableName, filePath, BulkLoadOptions.defaults());
    }

    BulkInsertQuery(String tableName, String filePath, BulkLoadOptions options) {
        this.tableName = tableName;
        this.filePath = filePath;
        this.options = options == null ? BulkLoadOptions.defaults() : options;
        String lower = filePath.toLowerCase(Locale.ROOT);
        if (lower.endsWith(".csv")) {
            this.format = "csv";
        } else if (lower.endsWith(".tsv")) {
            this.format = "tsv";
        } else if (lower.endsWith(".jsonl") || lower.endsWith(".ndjson")) {
            this.format = "jsonl";
        } else if (lower.endsWith(".avro")) {
            this.format = "avro";
        } else {
            throw new IllegalArgumentException(
                    "Unsupported BULK INSERT file format (expected .csv, .tsv, .jsonl or .avro): " + filePath);
        }
    }

    String getTableName() {
        return tableName;
    }

    String getFilePath() {
        return filePath;
    }

    Path getPath() {
        return Path.of(filePath);
    }

    String getFormat() {
        return format;
    }

    BulkLoadOptions getOptions() {
        return options;
    }

    @Override
    public String execute(Table table) {
        throw new UnsupportedOperationException("BULK INSERT requires a database");
    }
}
