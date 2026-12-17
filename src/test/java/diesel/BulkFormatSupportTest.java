package diesel;

import diesel.storage.avro.AvroDataFileWriter;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Prompt 4 #155: every advertised file format loads through BULK INSERT. */
@Tag("query-full")
class BulkFormatSupportTest {
    private Database database;

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
        database.executeQuery(
                "CREATE TABLE FMT (ID LONG PRIMARY KEY, NAME STRING, AGE INTEGER, ACTIVE BOOLEAN)", null);
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void csvTsvJsonlAndAvroAllLoad() throws IOException {
        Path csv = write("fmt.csv", """
                ID,NAME,AGE,ACTIVE
                1,Alice,25,true
                2,Bob,30,false
                """);
        Path tsv = tempDir.resolve("fmt.tsv");
        try (BufferedWriter w = Files.newBufferedWriter(tsv, StandardCharsets.UTF_8)) {
            w.write("ID\tNAME\tAGE\tACTIVE\n");
            w.write("3\tCarol\t35\ttrue\n");
            w.write("4\tDave\t40\tfalse\n");
        }
        Path jsonl = write("fmt.jsonl", """
                {"ID":"5","NAME":"Eve","AGE":"45","ACTIVE":true}
                {"ID":"6","NAME":"Frank","AGE":"50","ACTIVE":false}
                """);
        Path avro = writeAvro();

        load(csv);
        load(tsv);
        load(jsonl);
        load(avro);

        assertEquals(8L, count());
        for (int id = 1; id <= 8; id++) {
            List<?> rows = rows("SELECT NAME, AGE, ACTIVE FROM FMT WHERE ID = " + id);
            assertEquals(1, rows.size(), "missing row " + id);
            Map<?, ?> row = (Map<?, ?>) rows.get(0);
            assertTrue(String.valueOf(row.get("NAME")).length() > 0);
            assertTrue(((Number) row.get("AGE")).intValue() > 0);
        }
        assertEquals(Boolean.TRUE, value(rows("SELECT ACTIVE FROM FMT WHERE ID = 1").get(0), "ACTIVE"));
        assertEquals(Boolean.FALSE, value(rows("SELECT ACTIVE FROM FMT WHERE ID = 6").get(0), "ACTIVE"));
    }

    private void load(Path file) {
        Object result = database.executeQuery("BULK INSERT INTO FMT FROM '" + sqlPath(file) + "'", null);
        assertTrue(result.toString().contains("Bulk inserted 2 rows"), result.toString());
    }

    private Path writeAvro() throws IOException {
        Path file = tempDir.resolve("fmt.avro");
        List<String> columns = List.of("ID", "NAME", "AGE", "ACTIVE");
        Map<String, Class<?>> types = new LinkedHashMap<>();
        types.put("ID", Long.class);
        types.put("NAME", String.class);
        types.put("AGE", Integer.class);
        types.put("ACTIVE", Boolean.class);
        AvroDataFileWriter writer = new AvroDataFileWriter(columns, types, file.toFile());
        try {
            for (int id = 7; id <= 8; id++) {
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("ID", (long) id);
                row.put("NAME", "User" + id);
                row.put("AGE", 55 + id);
                row.put("ACTIVE", id % 2 == 1);
                writer.writeRow(row);
            }
            writer.flush();
        } finally {
            writer.close();
        }
        return file;
    }

    private Path write(String name, String content) throws IOException {
        Path path = tempDir.resolve(name);
        Files.writeString(path, content);
        return path;
    }

    private long count() {
        List<?> rows = rows("SELECT COUNT(*) AS N FROM FMT");
        return ((Number) value(rows.get(0), "N")).longValue();
    }

    @SuppressWarnings("unchecked")
    private List<?> rows(String sql) {
        return (List<?>) database.executeQuery(sql, null);
    }

    private static Object value(Object row, String column) {
        return ((Map<?, ?>) row).get(column);
    }

    private static String sqlPath(Path path) {
        return path.toAbsolutePath().toString().replace('\\', '/');
    }
}
