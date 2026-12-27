package diesel.bulk;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Prompt 4 #155: streaming CSV/TSV reader with a header row and RFC4180 quoting. */
public final class CsvBulkReader implements BulkFileReader {
    private static final String BOM = "\uFEFF";

    private final Path path;
    private final char delimiter;
    private final BufferedReader reader;
    private final String[] columns;
    private final Set<String> seenColumns = new HashSet<>();
    private int physicalLine;
    private int rowLine;
    private boolean firstLine = true;
    private boolean eof;
    private boolean closed;
    private Map<String, Object> nextRow;

    public CsvBulkReader(Path path, char delimiter) throws IOException {
        this.path = path;
        this.delimiter = delimiter;
        this.reader = Files.newBufferedReader(path, StandardCharsets.UTF_8);
        String header = readLogicalRecord();
        if (header == null) {
            close();
            throw new IOException("Bulk file is empty: " + path);
        }
        List<Field> headerFields = parseFields(header, physicalLine);
        this.columns = new String[headerFields.size()];
        for (int i = 0; i < headerFields.size(); i++) {
            String name = headerFields.get(i).text().trim();
            if (name.isEmpty()) {
                close();
                throw new IOException("Empty column name in header of " + path);
            }
            if (!seenColumns.add(name.toUpperCase(Locale.ROOT))) {
                close();
                throw new IOException("Duplicate column '" + name + "' in header of " + path);
            }
            columns[i] = name;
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
        rowLine = recordStartLine;
        List<Field> fields = parseFields(logicalRecord, rowLine);
        if (fields.size() != columns.length) {
            throw new IOException(location() + ": expected " + columns.length + " values but found "
                    + fields.size());
        }
        Map<String, Object> row = new HashMap<>();
        for (int i = 0; i < columns.length; i++) {
            Field field = fields.get(i);
            row.put(columns[i], field.text().isEmpty() && !field.quoted() ? null : field.text());
        }
        nextRow = row;
        return true;
    }

    @Override
    public Map<String, Object> next() throws IOException {
        if (!hasNext()) {
            throw new IOException("No more rows in " + path);
        }
        Map<String, Object> row = nextRow;
        nextRow = null;
        return row;
    }

    @Override
    public String location() {
        return path + ":" + (rowLine == 0 ? physicalLine : rowLine);
    }

    @Override
    public void close() throws IOException {
        if (!closed) {
            closed = true;
            reader.close();
        }
    }

    private int recordStartLine;

    private String readLogicalRecord() throws IOException {
        String line = physicalLine();
        while (line != null && line.isEmpty()) {
            line = physicalLine();
        }
        if (line == null) {
            return null;
        }
        recordStartLine = physicalLine;
        StringBuilder logicalRecord = new StringBuilder(line);
        while (quoteToggles(logicalRecord.toString()) % 2 != 0) {
            String continuation = physicalLine();
            if (continuation == null) {
                break;
            }
            logicalRecord.append('\n').append(continuation);
        }
        return logicalRecord.toString();
    }

    private String physicalLine() throws IOException {
        String line = reader.readLine();
        if (line == null) {
            return null;
        }
        physicalLine++;
        if (firstLine) {
            firstLine = false;
            if (line.startsWith(BOM)) {
                line = line.substring(BOM.length());
            }
        }
        return line;
    }

    private static int quoteToggles(String text) {
        int toggles = 0;
        boolean inQuotes = false;
        int i = 0;
        while (i < text.length()) {
            if (text.charAt(i) == '"') {
                if (inQuotes && i + 1 < text.length() && text.charAt(i + 1) == '"') {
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
                i = inQuotes ? consumeQuoted(i) : consumeUnquoted(i);
                i++;
            }
            if (inQuotes) {
                throw new IOException(path + ":" + line + ": unterminated quoted field");
            }
            fields.add(new Field(value.toString(), quoted));
            return fields;
        }

        private int consumeQuoted(int i) {
            char c = logicalRecord.charAt(i);
            if (c == '"') {
                if (i + 1 < logicalRecord.length() && logicalRecord.charAt(i + 1) == '"') {
                    value.append('"');
                    return i + 1;
                }
                inQuotes = false;
                return i;
            }
            value.append(c);
            return i;
        }

        private int consumeUnquoted(int i) {
            char c = logicalRecord.charAt(i);
            if (c == '"' && value.length() == 0) {
                inQuotes = true;
                quoted = true;
            } else if (c == delimiter) {
                fields.add(new Field(value.toString(), quoted));
                value.setLength(0);
                quoted = false;
            } else {
                value.append(c);
            }
            return i;
        }
    }

    private record Field(String text, boolean quoted) {
    }
}
