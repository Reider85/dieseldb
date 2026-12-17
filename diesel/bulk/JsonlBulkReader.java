package diesel.bulk;

import diesel.storage.json.JsonEvent;
import diesel.storage.json.JsonParserConfig;
import diesel.storage.json.JsonStreamParser;
import diesel.storage.json.JsonStreams;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/** Prompt 4 #155: streaming JSON Lines reader (one JSON object per line). */
public final class JsonlBulkReader implements BulkFileReader {
    private static final String BOM = "\uFEFF";

    private final Path path;
    private final BufferedReader reader;
    private int physicalLine;
    private int rowLine;
    private boolean firstLine = true;
    private boolean eof;
    private boolean closed;
    private Map<String, Object> nextRow;

    public JsonlBulkReader(Path path) throws IOException {
        this.path = path;
        this.reader = Files.newBufferedReader(path, StandardCharsets.UTF_8);
    }

    @Override
    public boolean hasNext() throws IOException {
        if (nextRow != null) {
            return true;
        }
        if (eof) {
            return false;
        }
        String line = reader.readLine();
        while (line != null && line.trim().isEmpty()) {
            line = reader.readLine();
            if (line != null) {
                physicalLine++;
            }
        }
        if (line == null) {
            eof = true;
            return false;
        }
        physicalLine++;
        if (firstLine) {
            firstLine = false;
            if (line.startsWith(BOM)) {
                line = line.substring(BOM.length());
            }
        }
        rowLine = physicalLine;
        nextRow = parseObject(line, rowLine);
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

    private Map<String, Object> parseObject(String line, int lineNumber) throws IOException {
        Map<String, Object> row = new LinkedHashMap<>();
        try (JsonStreamParser parser = JsonStreams.createParser(new StringReader(line),
                JsonParserConfig.defaults())) {
            JsonEvent event = parser.nextToken();
            if (event != JsonEvent.START_OBJECT) {
                throw new IOException(locationFor(lineNumber) + ": expected a JSON object");
            }
            while (true) {
                event = parser.nextToken();
                if (event == JsonEvent.END_OBJECT || event == JsonEvent.END_INPUT) {
                    return row;
                }
                if (event != JsonEvent.FIELD_NAME) {
                    throw new IOException(locationFor(lineNumber) + ": expected a field name");
                }
                String name = parser.currentName();
                event = parser.nextToken();
                switch (event) {
                    case VALUE_STRING, VALUE_NUMBER_INT, VALUE_NUMBER_FLOAT -> row.put(name, parser.getText());
                    case VALUE_TRUE -> row.put(name, Boolean.TRUE);
                    case VALUE_FALSE -> row.put(name, Boolean.FALSE);
                    case VALUE_NULL -> row.put(name, null);
                    case START_OBJECT, START_ARRAY -> {
                        parser.skipChildren();
                        throw new IOException(locationFor(lineNumber)
                                + ": nested values are not supported in BULK INSERT JSONL field '" + name + "'");
                    }
                    default -> throw new IOException(locationFor(lineNumber)
                            + ": unexpected JSON event " + event + " for field '" + name + "'");
                }
            }
        } catch (RuntimeException e) {
            throw new IOException(locationFor(lineNumber) + ": " + e.getMessage(), e);
        }
    }

    private String locationFor(int lineNumber) {
        return path + ":" + lineNumber;
    }
}
