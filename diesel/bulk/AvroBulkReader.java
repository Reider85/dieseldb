package diesel.bulk;

import diesel.storage.avro.AvroDataFileReader;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;

import java.io.IOException;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/** Prompt 4 #155: streaming reader for Avro object-container files. */
public final class AvroBulkReader implements BulkFileReader {
    private final Path path;
    private final AvroDataFileReader reader;
    private int rowNumber;
    private boolean closed;

    public AvroBulkReader(Path path) throws IOException {
        this.path = path;
        this.reader = new AvroDataFileReader(path.toFile());
    }

    @Override
    public boolean hasNext() {
        return reader.hasNext();
    }

    @Override
    public Map<String, Object> next() throws IOException {
        GenericRecord avroRecord = reader.nextRecord();
        rowNumber++;
        Map<String, Object> row = new LinkedHashMap<>();
        for (Schema.Field field : avroRecord.getSchema().getFields()) {
            Object value = avroRecord.get(field.name());
            if (value instanceof Utf8 utf8) {
                value = utf8.toString();
            }
            row.put(field.name(), value);
        }
        return row;
    }

    @Override
    public String location() {
        return path + ":record " + rowNumber;
    }

    @Override
    public void close() throws IOException {
        if (!closed) {
            closed = true;
            reader.close();
        }
    }
}
