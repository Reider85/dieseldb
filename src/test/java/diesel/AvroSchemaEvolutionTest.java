package diesel;

import diesel.storage.avro.AvroDataFileReader;
import org.apache.avro.AvroTypeException;
import org.apache.avro.Schema;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

@Tag("storage")
@StorageType("avro")
class AvroSchemaEvolutionTest {

    private static final String V1 = """
            {"type":"record","name":"User","fields":[
              {"name":"id","type":"long"}
            ]}
            """;
    private static final String V2 = """
            {"type":"record","name":"User","fields":[
              {"name":"id","type":"long"},
              {"name":"phone","type":["string","null"],"default":"unknown"}
            ]}
            """;
    private static final String V2_WITHOUT_DEFAULT = """
            {"type":"record","name":"User","fields":[
              {"name":"id","type":"long"},
              {"name":"phone","type":["string","null"]}
            ]}
            """;

    @TempDir
    Path tempDir;

    @Test
    void testReaderDefaultForFieldMissingFromWriterSchema() throws IOException {
        Schema writerSchema = new Schema.Parser().parse(V1);
        Schema readerSchema = new Schema.Parser().parse(V2);
        Path file = writeUser("users-v1.avro", writerSchema, 1L);

        try (AvroDataFileReader reader = new AvroDataFileReader(file.toFile(), readerSchema)) {
            assertTrue(reader.isReaderSchemaCompatible());
            assertEquals(writerSchema, reader.getWriterSchema());
            assertEquals(readerSchema, reader.getReaderSchema());
            assertEquals("null", reader.getCodecName());
            GenericRecord row = reader.nextRecord();
            assertEquals(readerSchema, row.getSchema());
            assertEquals(1L, row.get("id"));
            assertEquals("unknown", row.get("phone").toString());
            assertFalse(reader.hasNext());
        }
    }

    @Test
    void testExplicitNullIsNotReplacedWithReaderDefault() throws IOException {
        Schema writerSchema = new Schema.Parser().parse(V2);
        Schema readerSchema = new Schema.Parser().parse(V2);
        Path file = writeUser("users-v2.avro", writerSchema, 2L);

        try (AvroDataFileReader reader = new AvroDataFileReader(file.toFile(), readerSchema)) {
            assertTrue(reader.isReaderSchemaCompatible());
            assertEquals(readerSchema, reader.getReaderSchema());
            assertEquals("null", reader.getCodecName());
            GenericRecord row = reader.nextRecord();
            assertEquals(readerSchema, row.getSchema());
            assertEquals(2L, row.get("id"));
            assertNull(row.get("phone"));
            assertFalse(reader.hasNext());
        }
    }

    @Test
    void testNullableUnionWithoutDefaultDoesNotResolveMissingField() throws IOException {
        Schema writerSchema = new Schema.Parser().parse(V1);
        Schema readerSchema = new Schema.Parser().parse(V2_WITHOUT_DEFAULT);
        Path file = writeUser("users-v1-no-default.avro", writerSchema, 1L);

        // A nullable type permits an encoded null, but it cannot supply a
        // value for a field that is absent from the writer schema.
        try (AvroDataFileReader reader = new AvroDataFileReader(file.toFile(), readerSchema)) {
            assertTrue(reader.isReaderSchemaCompatible(), "same record fullname");
            assertEquals(readerSchema, reader.getReaderSchema());
            AvroTypeException error = assertThrows(AvroTypeException.class, reader::nextRecord);
            assertTrue(error.getMessage().contains("phone"), error.getMessage());
        }
    }

    private Path writeUser(String filename, Schema schema, long id) throws IOException {
        Path file = tempDir.resolve(filename);
        GenericRecord row = new GenericData.Record(schema);
        row.put("id", id);
        if (schema.getField("phone") != null) {
            row.put("phone", null);
        }
        try (DataFileWriter<GenericRecord> writer = new DataFileWriter<>(new GenericDatumWriter<>(schema))) {
            writer.setCodec(CodecFactory.nullCodec());
            writer.create(schema, file.toFile());
            writer.append(row);
        }
        return file;
    }
}
