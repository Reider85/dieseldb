package diesel.bulk;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Prompt 4 #156: streaming reader for PostgreSQL COPY data. Supports both
 * text (backslash-escaped, {@code \N} NULL) and CSV (quoted fields, RFC4180
 * style) formats with configurable delimiter, header, NULL string, quote and
 * escape characters. Multi-line quoted CSV fields are assembled into one
 * logical record.
 */
public final class CopyDelimitedReader implements BulkFileReader {
    private static final String BOM = "\uFEFF";

    private final String location;
    private final CopyOptions options;
    private final BufferedReader reader;
    private final List<String> columns;
    private int lineNumber;
    private boolean firstLine = true;
    private boolean eof;
    private boolean closed;
    private Map<String, Object> nextRow;

    public CopyDelimitedReader(Path path, CopyOptions options, List<String> tableColumns) throws IOException {
        this(Files.newBufferedReader(path, StandardCharsets.UTF_8), path.toString(), options, tableColumns);
    }

    public CopyDelimitedReader(BufferedReader reader, String location,
                               CopyOptions options, List<String> tableColumns) throws IOException {
        this.location = location;
        this.options = options;
        this.reader = reader;
        if (options.header()) {
            String header = readLogicalRecord();
            if (header == null) {
                close();
                throw new IOException(location + ": COPY input is empty");
            }
            List<Field> fields = parseFields(header, lineNumber);
            List<String> names = new ArrayList<>();
            Set<String> seen = new HashSet<>();
            for (Field field : fields) {
                String name = field.text().trim();
                if (name.isEmpty()) {
                    close();
                    throw new IOException(location + ":" + lineNumber + ": empty column name in COPY header");
                }
                if (!seen.add(name.toUpperCase(Locale.ROOT))) {
                    close();
                    throw new IOException(location + ":" + lineNumber + ": duplicate column '" + name + "'");
                }
                names.add(name);
            }
            this.columns = names;
        } else {
            this.columns = new ArrayList<>(tableColumns);
        }
    }

    @Override
    public boolean hasNext() throws IOException {
        if (nextRow != null) {
            return true;
        }
        if (eof) {
            return false;
        }
        String logicalRecord = readLogicalRecord();
        if (logicalRecord == null) {
            eof = true;
            return false;
        }
        int startLine = lineNumber;
        List<Field> fields = parseFields(logicalRecord, startLine);
        if (fields.size() != columns.size()) {
            throw new IOException(location() + ": expected " + columns.size()
                    + " values but found " + fields.size());
        }
        Map<String, Object> row = new LinkedHashMap<>();
        for (int i = 0; i < columns.size(); i++) {
            Field field = fields.get(i);
            String text = field.text();
            boolean nullField = text.equals(options.nullString())
                    && (options.isCsv() && !field.quoted() || !options.isCsv());
            if (options.isCsv() && !field.quoted() && text.isEmpty()) {
                nullField = true;
            }
            row.put(columns.get(i), nullField ? null : text);
        }
        nextRow = row;
        return true;
    }

    @Override
    public Map<String, Object> next() throws IOException {
        if (!hasNext()) {
            throw new IOException("No more COPY rows in " + location);
        }
        Map<String, Object> row = nextRow;
        nextRow = null;
        return row;
    }

    @Override
    public String location() {
        return location + ":" + lineNumber;
    }

    @Override
    public void close() throws IOException {
        if (!closed) {
            closed = true;
            reader.close();
        }
    }

    private String readLogicalRecord() throws IOException {
        String line = readPhysicalLine();
        while (line != null && line.isEmpty()) {
            line = readPhysicalLine();
        }
        if (line == null) {
            return null;
        }
        StringBuilder logicalRecord = new StringBuilder(line);
        if (options.isCsv()) {
            while (quoteToggles(logicalRecord.toString()) % 2 != 0) {
                String continuation = readPhysicalLine();
                if (continuation == null) {
                    break;
                }
                logicalRecord.append('\n').append(continuation);
            }
        }
        return logicalRecord.toString();
    }

    private String readPhysicalLine() throws IOException {
        String line = reader.readLine();
        if (line == null) {
            return null;
        }
        lineNumber++;
        if (firstLine) {
            firstLine = false;
            if (line.startsWith(BOM)) {
                line = line.substring(BOM.length());
            }
        }
        return line;
    }

    private int quoteToggles(String text) {
        int toggles = 0;
        boolean inQuotes = false;
        int i = 0;
        while (i < text.length()) {
            char c = text.charAt(i);
            if (c == options.quote()) {
                if (inQuotes && i + 1 < text.length() && text.charAt(i + 1) == options.quote()) {
                    i++;
                } else {
                    inQuotes = !inQuotes;
                    toggles++;
                }
            }
            i++;
        }
        return toggles;
    }

    private List<Field> parseFields(String logicalRecord, int line) throws IOException {
        return new FieldParser(logicalRecord, line).parse();
    }

    private final class FieldParser {
        private final String logicalRecord;
        private final int line;
        private final List<Field> fields = new ArrayList<>();
        private final StringBuilder value = new StringBuilder();
        private boolean inQuotes;
        private boolean quoted;

        FieldParser(String logicalRecord, int line) {
            this.logicalRecord = logicalRecord;
            this.line = line;
        }

        List<Field> parse() throws IOException {
            int i = 0;
            while (i < logicalRecord.length()) {
                if (!options.isCsv()) {
                    i = consumeText(i);
                } else if (inQuotes) {
                    i = consumeQuoted(i);
                } else {
                    i = consumeUnquoted(i);
                }
                i++;
            }
            if (inQuotes) {
                throw new IOException(location + ":" + line + ": unterminated quoted field");
            }
            fields.add(new Field(value.toString(), quoted));
            return fields;
        }

        private int consumeText(int i) {
            char c = logicalRecord.charAt(i);
            if (c == options.escape() && i + 1 < logicalRecord.length()) {
                char next = logicalRecord.charAt(++i);
                String nullString = options.nullString();
                if (nullString.length() >= 2 && nullString.charAt(0) == options.escape()
                        && nullString.charAt(1) == next) {
                    value.append(nullString);
                } else {
                    value.append(unescapeText(next));
                }
            } else if (c == options.delimiter()) {
                fields.add(new Field(value.toString(), false));
                value.setLength(0);
            } else {
                value.append(c);
            }
            return i;
        }

        private int consumeQuoted(int i) {
            char c = logicalRecord.charAt(i);
            if (c == options.escape() && options.escape() != options.quote()
                    && i + 1 < logicalRecord.length()) {
                value.append(logicalRecord.charAt(++i));
            } else if (c == options.quote()) {
                if (i + 1 < logicalRecord.length() && logicalRecord.charAt(i + 1) == options.quote()) {
                    value.append(options.quote());
                    i++;
                } else {
                    inQuotes = false;
                }
            } else {
                value.append(c);
            }
            return i;
        }

        private int consumeUnquoted(int i) {
            char c = logicalRecord.charAt(i);
            if (c == options.quote() && value.length() == 0) {
                inQuotes = true;
                quoted = true;
            } else if (c == options.escape() && options.escape() != options.quote()
                    && i + 1 < logicalRecord.length()) {
                value.append(logicalRecord.charAt(++i));
            } else if (c == options.delimiter()) {
                fields.add(new Field(value.toString(), quoted));
                value.setLength(0);
                quoted = false;
            } else {
                value.append(c);
            }
            return i;
        }
    }

    private static char unescapeText(char c) {
        return switch (c) {
            case 't' -> '\t';
            case 'n' -> '\n';
            case 'r' -> '\r';
            default -> c;
        };
    }

    private record Field(String text, boolean quoted) {
    }
}
