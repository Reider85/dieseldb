package diesel.bulk;

import java.io.BufferedWriter;
import java.io.IOException;
import java.util.List;

/**
 * Prompt 4 #156: formats COPY output rows in PostgreSQL text or CSV format.
 * Text output backslash-escapes the delimiter, backslash, tab, newline and
 * carriage return; CSV output quotes fields containing the delimiter, quote
 * or line breaks and writes NULL as the configured null string.
 */
public final class CopyDelimitedWriter implements AutoCloseable {
    private final BufferedWriter writer;
    private final CopyOptions options;

    public CopyDelimitedWriter(BufferedWriter writer, CopyOptions options) {
        this.writer = writer;
        this.options = options;
    }

    /** Writes the header line with the given column names. */
    public void writeHeader(List<String> columns) throws IOException {
        writeLine(formatRow(List.copyOf(columns), options));
    }

    /** Writes one data row followed by a line terminator. */
    public void writeRow(List<Object> values) throws IOException {
        writeLine(formatRow(values, options));
    }

    private void writeLine(String line) throws IOException {
        writer.write(line);
        writer.write('\n');
    }

    /** Formats one row WITHOUT a trailing line terminator (used by libpq CopyData). */
    public static String formatRow(List<?> values, CopyOptions options) {
        StringBuilder row = new StringBuilder(128);
        for (int i = 0; i < values.size(); i++) {
            if (i > 0) {
                row.append(options.delimiter());
            }
            row.append(formatValue(values.get(i), options));
        }
        return row.toString();
    }

    private static String formatValue(Object value, CopyOptions options) {
        if (value == null) {
            return options.nullString();
        }
        String raw = value.toString();
        if (!options.isCsv()) {
            return escapeText(raw, options);
        }
        boolean needsQuotes = raw.indexOf(options.delimiter()) >= 0
                || raw.indexOf(options.quote()) >= 0
                || raw.indexOf('\n') >= 0
                || raw.indexOf('\r') >= 0;
        if (!needsQuotes) {
            return raw;
        }
        StringBuilder quoted = new StringBuilder(raw.length() + 2);
        quoted.append(options.quote());
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if (options.escape() == options.quote() && c == options.quote()) {
                quoted.append(options.quote()).append(options.quote());
            } else if (options.escape() != options.quote() && c == options.escape()) {
                quoted.append(options.escape()).append(options.escape());
            } else {
                quoted.append(c);
            }
        }
        // A different escape character must still escape the quote itself.
        if (options.escape() != options.quote()) {
            int index = 0;
            while ((index = indexOfUnescaped(quoted, options.quote(), options.escape(), index)) >= 0) {
                quoted.insert(index, options.escape());
                index += 2;
            }
        }
        return quoted.toString();
    }

    private static int indexOfUnescaped(StringBuilder text, char target, char escape, int from) {
        int i = from;
        while (i < text.length()) {
            char c = text.charAt(i);
            if (c == escape && i + 1 < text.length()) {
                i++;
            } else if (c == target) {
                return i;
            }
            i++;
        }
        return -1;
    }

    private static String escapeText(String raw, CopyOptions options) {
        StringBuilder escaped = new StringBuilder(raw.length() + 8);
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            switch (c) {
                case '\\' -> escaped.append(options.escape()).append(options.escape());
                case '\t' -> escaped.append(options.escape()).append('t');
                case '\n' -> escaped.append(options.escape()).append('n');
                case '\r' -> escaped.append(options.escape()).append('r');
                default -> {
                    if (c == options.delimiter()) {
                        escaped.append(options.escape()).append(c);
                    } else {
                        escaped.append(c);
                    }
                }
            }
        }
        return escaped.toString();
    }

    public void flush() throws IOException {
        writer.flush();
    }

    @Override
    public void close() throws IOException {
        writer.close();
    }
}
