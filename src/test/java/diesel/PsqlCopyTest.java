package diesel;

import diesel.net.libpq.LibpqProtocol;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Prompt 4 #156: psql-compatible COPY over the libpq wire protocol. psql is
 * not installed here, so the test client emits exactly the messages psql's
 * client-side {@code \copy} sends (COPY ... FROM STDIN / TO STDOUT).
 */
@Tag("network")
class PsqlCopyTest {
    private record Msg(byte type, byte[] payload) {
        String tag() {
            return new String(payload, StandardCharsets.UTF_8).replace("\0", "");
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            return o instanceof Msg other
                    && type == other.type
                    && Arrays.equals(payload, other.payload);
        }

        @Override
        public int hashCode() {
            return 31 * Byte.hashCode(type) + Arrays.hashCode(payload);
        }

        @Override
        public String toString() {
            return "Msg[type=" + type + ", payload=" + Arrays.toString(payload) + "]";
        }
    }

    @TempDir
    Path tempDir;

    private Database database;
    private LibpqServer server;
    private Socket socket;
    private DataInputStream input;
    private java.io.OutputStream output;
    private int port;

    @BeforeEach
    void setUp() throws Exception {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE T (ID LONG PRIMARY KEY, NAME STRING, AGE INTEGER)", null);
        try (ServerSocket probe = new ServerSocket(0)) {
            port = probe.getLocalPort();
        }
        server = new LibpqServer(database, port, "password");
        Thread thread = new Thread(() -> {
            try {
                server.start();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }, "libpq-copy-test");
        thread.setDaemon(true);
        thread.start();
        awaitListening();
        socket = new Socket("localhost", port);
        input = new DataInputStream(socket.getInputStream());
        output = socket.getOutputStream();
        sendRealPsqlStartup();
        readUntil('Z');
    }

    @AfterEach
    void tearDown() throws Exception {
        if (socket != null) {
            socket.close();
        }
        if (server != null) {
            server.stop();
        }
        if (database != null) {
            database.close();
        }
    }

    @Test
    void psqlBackslashCopyFromStreamsDataIntoTable() throws Exception {
        sendQuery("COPY T FROM STDIN WITH (FORMAT csv, HEADER true)");
        assertEquals('G', readMessage().type());
        sendCopyData("ID,NAME,AGE\n1,Alice,25\n");
        sendCopyData("2,Bob,30\n");
        sendCopyDone();
        Msg complete = readUntil('C');
        assertEquals("COPY 2", complete.tag());
        assertEquals('Z', readMessage().type());

        List<?> rows = rows("SELECT ID, NAME FROM T ORDER BY ID");
        assertEquals(2, rows.size());
        assertEquals("Alice", value(rows.get(0), "NAME"));
    }

    @Test
    void psqlBackslashCopyToStreamsRowsAsCopyData() throws Exception {
        database.executeQuery("INSERT INTO T (ID, NAME, AGE) VALUES (1, 'Alice', 25)", null);
        database.executeQuery("INSERT INTO T (ID, NAME, AGE) VALUES (2, 'Bob', 30)", null);

        sendQuery("COPY T TO STDOUT WITH (FORMAT csv, HEADER true)");
        assertEquals('H', readMessage().type());
        ByteArrayOutputStream exported = new ByteArrayOutputStream();
        Msg message;
        while ((message = readMessage()).type() != 'c') {
            assertEquals('d', message.type());
            exported.write(message.payload());
        }
        assertEquals("ID,NAME,AGE\n1,Alice,25\n2,Bob,30\n", exported.toString(StandardCharsets.UTF_8));
        assertEquals("COPY 2", readUntil('C').tag());
        assertEquals('Z', readMessage().type());
    }

    @Test
    void literalBackslashCopyMetaCommandLoadsServerSideFile() throws Exception {
        Path file = tempDir.resolve("psql.csv");
        Files.writeString(file, "1,Alice,25\n2,Bob,30\n");
        sendQuery("\\copy T FROM '" + sqlPath(file) + "' WITH (FORMAT csv, HEADER false)");
        Msg complete = readUntil('C');
        assertEquals("COPY 2", complete.tag());
        assertEquals('Z', readMessage().type());
        assertEquals(2L, count());
    }

    @Test
    void failingCopyFromStdinRollsBackAndReportsError() throws Exception {
        sendQuery("COPY T FROM STDIN WITH (FORMAT csv, HEADER true)");
        assertEquals('G', readMessage().type());
        sendCopyData("ID,NAME,AGE\n1,Alice,25\n1,Duplicate,30\n");
        sendCopyDone();
        Msg error = readUntil('E');
        assertTrue(error.tag().contains("COPY FROM STDIN failed"));
        assertEquals('Z', readMessage().type());
        assertEquals(0L, count());
    }

    @Test
    void copyFromStdinRejectsUnknownOption() throws Exception {
        sendQuery("COPY T FROM STDIN WITH (FORMAT csv, FOO true)");
        Msg error = readUntil('E');
        assertTrue(error.tag().contains("Unsupported COPY option: FOO"));
        assertEquals('Z', readMessage().type());
        RuntimeException embedded = assertThrows(RuntimeException.class,
                () -> database.executeQuery("COPY T FROM STDIN", null));
        assertTrue(embedded.getMessage().contains("libpq client"));
    }

    private void awaitListening() throws Exception {
        if (!TestWaitHelper.waitForServerReady(port, java.time.Duration.ofSeconds(5))) {
            throw new java.io.IOException("Server did not start listening within 5s");
        }
    }

    /** Real libpq startup: length-prefixed, no message type byte. */
    private void sendRealPsqlStartup() throws IOException {
        byte[] params = "user\0postgres\0database\0postgres\0\0".getBytes(StandardCharsets.UTF_8);
        byte[] payload = new byte[4 + params.length];
        ByteBuffer body = ByteBuffer.wrap(payload);
        body.putInt(LibpqProtocol.PROTOCOL_VERSION);
        body.put(params);
        ByteBuffer frame = ByteBuffer.allocate(4 + payload.length);
        frame.putInt(4 + payload.length);
        frame.put(payload);
        output.write(frame.array());
        output.flush();
    }

    private void sendQuery(String sql) throws IOException {
        output.write(LibpqProtocol.encodeMessage((byte) 'Q', sql.getBytes(StandardCharsets.UTF_8)));
        output.flush();
    }

    private void sendCopyData(String rows) throws IOException {
        output.write(LibpqProtocol.encodeCopyData(rows.getBytes(StandardCharsets.UTF_8)));
        output.flush();
    }

    private void sendCopyDone() throws IOException {
        output.write(LibpqProtocol.encodeCopyDone());
        output.flush();
    }

    private Msg readMessage() throws IOException {
        byte type = input.readByte();
        byte[] lengthBytes = input.readNBytes(4);
        if (lengthBytes.length != 4) {
            throw new IOException("Truncated libpq message header");
        }
        int length = ByteBuffer.wrap(lengthBytes).getInt();
        byte[] payload = new byte[length - 4];
        input.readFully(payload);
        return new Msg(type, payload);
    }

    private Msg readUntil(char type) throws IOException {
        List<Msg> ignored = new ArrayList<>();
        while (true) {
            Msg message = readMessage();
            if (message.type() == type) {
                return message;
            }
            ignored.add(message);
        }
    }

    private long count() {
        List<?> rows = rows("SELECT COUNT(*) AS N FROM T");
        return ((Number) value(rows.get(0), "N")).longValue();
    }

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
