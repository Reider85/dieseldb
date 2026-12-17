package diesel.bulk;

import java.util.Locale;

/**
 * Prompt 4 #156: parsed options of a PostgreSQL-compatible {@code COPY}
 * statement. Defaults follow PostgreSQL: tab-delimited text with {@code \N}
 * as the NULL marker; {@code FORMAT csv} switches to the CSV defaults.
 */
public final class CopyOptions {

    public enum Format { TEXT, CSV }

    private final Format format;
    private final char delimiter;
    private final boolean header;
    private final String nullString;
    private final char quote;
    private final char escape;
    private final BulkLoadOptions load;

    public CopyOptions(Format format, char delimiter, boolean header,
                       String nullString, char quote, char escape) {
        this(format, delimiter, header, nullString, quote, escape, BulkLoadOptions.defaults());
    }

    public CopyOptions(Format format, char delimiter, boolean header,
                       String nullString, char quote, char escape, BulkLoadOptions load) {
        this.format = format;
        this.delimiter = delimiter;
        this.header = header;
        this.nullString = nullString;
        this.quote = quote;
        this.escape = escape;
        this.load = load == null ? BulkLoadOptions.defaults() : load;
    }

    /** Returns the PostgreSQL defaults for the given format. */
    public static CopyOptions defaultsFor(Format format) {
        if (format == Format.CSV) {
            return new CopyOptions(Format.CSV, ',', false, "", '"', '"');
        }
        return new CopyOptions(Format.TEXT, '\t', false, "\\N", '"', '\\');
    }

    public Format format() {
        return format;
    }

    public char delimiter() {
        return delimiter;
    }

    public boolean header() {
        return header;
    }

    public String nullString() {
        return nullString;
    }

    public char quote() {
        return quote;
    }

    public char escape() {
        return escape;
    }

    public BulkLoadOptions load() {
        return load;
    }

    public CopyOptions withLoad(BulkLoadOptions value) {
        return new CopyOptions(format, delimiter, header, nullString, quote, escape, value);
    }

    public boolean isCsv() {
        return format == Format.CSV;
    }

    public CopyOptions withHeader(boolean value) {
        return new CopyOptions(format, delimiter, value, nullString, quote, escape, load);
    }

    public CopyOptions withDelimiter(char value) {
        return new CopyOptions(format, value, header, nullString, quote, escape, load);
    }

    public CopyOptions withNullString(String value) {
        return new CopyOptions(format, delimiter, header, value, quote, escape, load);
    }

    public CopyOptions withQuote(char value) {
        return new CopyOptions(format, delimiter, header, nullString, value, escape, load);
    }

    public CopyOptions withEscape(char value) {
        return new CopyOptions(format, delimiter, header, nullString, quote, value, load);
    }

    @Override
    public String toString() {
        return "FORMAT " + format.name().toLowerCase(Locale.ROOT);
    }
}
