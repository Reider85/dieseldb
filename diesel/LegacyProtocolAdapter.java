package diesel;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.zip.GZIPOutputStream;

/**
 * Server side of the deprecated v1 protocol: plain Java Object Serialization
 * over a socket (prompt4.md #29).
 *
 * <p>The adapter listens on the separate {@code legacy.port} (default 5440) so
 * that pre-v2 clients keep working while the main port rejects Java
 * serialization outright. It reproduces the pre-prompt4#28 {@code ClientHandler}
 * byte for byte:
 *
 * <ul>
 *   <li>results travel as {@code [marker: 0x00|0x01][length: i32][bytes]} where
 *       {@code 0x01} means the bytes are GZIP compressed Java-serialized
 *       objects;</li>
 *   <li>prepare / close answers travel as bare serialized objects (no marker
 *       frame);</li>
 *   <li>the session opens with an optional
 *       {@link CompressionHandshakeMessage} answered by a
 *       {@link CompressionHandshakeResponse}.</li>
 * </ul>
 *
 * <p>This path is an acknowledged RCE vector (deserialization gadgets) and is
 * scheduled for removal in Phase 2 — see {@code KNOWN_LIMITATIONS.md}.
 */
final class LegacyProtocolAdapter {

    private static final Logger LOGGER = LoggerFactory.getLogger(LegacyProtocolAdapter.class);

    /** Algorithm advertised by the legacy protocol (the only one it ever used). */
    private static final String DEFAULT_ALGORITHM = "GZIP";

    private static int defaultCompressionThreshold = 4096;
    private static int defaultCompressionLevel = 6;

    static {
        defaultCompressionThreshold = ConfigLoader.getInt("compression.threshold.bytes", defaultCompressionThreshold);
        defaultCompressionLevel = ConfigLoader.getInt("compression.level", defaultCompressionLevel);
    }

    /** Session-scoped prepared statements, keyed by server-assigned id. */
    private final Map<String, PreparedStatement> preparedStatements = new ConcurrentHashMap<>();

    /** Session-scoped open cursors, keyed by cursor id. */
    private final Map<String, Cursor> cursors = new ConcurrentHashMap<>();

    private final Database database;
    private final Properties config;

    private Socket clientSocket;
    private ObjectOutputStream out;
    private ObjectInputStream in;
    private UUID transactionId;

    private boolean compressionEnabled;
    private int compressionThreshold;
    private int compressionLevel;

    LegacyProtocolAdapter(Database database, Properties config) {
        this.database = database;
        this.config = config == null ? new Properties() : config;
    }

    /**
     * Serves one legacy client connection until the client sends {@code EXIT}
     * or the socket times out / closes.
     *
     * @param clientSocket  the accepted socket
     * @param socketTimeout per-read timeout in milliseconds, or {@code -1} to
     *                       keep the inherited value
     * @throws IOException on unrecoverable stream failure
     */
    void handleConnection(Socket clientSocket, int socketTimeout) throws IOException {
        this.clientSocket = clientSocket;
        LOGGER.warn(
                "Legacy protocol (Java Object Serialization) connection from {} - deprecated, "
                        + "migrate the client to the v2 binary protocol",
                clientSocket.getInetAddress());
        if (socketTimeout > 0) {
            try {
                clientSocket.setSoTimeout(socketTimeout);
            } catch (SocketException e) {
                LOGGER.warn("Failed to set legacy socket timeout: {}", e.getMessage());
            }
        }

        this.compressionEnabled = true;
        this.compressionThreshold = Integer.parseInt(config.getProperty(
                "compression.threshold.bytes", String.valueOf(defaultCompressionThreshold)));
        this.compressionLevel = Integer.parseInt(config.getProperty(
                "compression.level", String.valueOf(defaultCompressionLevel)));

        try (ObjectOutputStream localOut = new ObjectOutputStream(clientSocket.getOutputStream());
                ObjectInputStream localIn = new ObjectInputStream(clientSocket.getInputStream())) {
            out = localOut;
            in = localIn;
            out.flush();
            serveSession();
        } finally {
            cleanup();
        }
    }

    /**
     * Reads legacy messages until EXIT, EOF, timeout or an unknown class.
     * The EOF/ClassNotFound handlers stay here (inside the try-with-resources
     * body) because {@link #writeError(String)} still needs the open stream;
     * resource closing and {@link #cleanup()} happen afterwards.
     *
     * @throws IOException on unrecoverable stream failure
     */
    private void serveSession() throws IOException {
        try {
            ReadOutcome first = readObjectIgnoringTimeout(true);
            if (first.timedOut()) {
                return; // Exit the connection on timeout
            }

            boolean serving = true;
            if (first.message() instanceof CompressionHandshakeMessage handshake) {
                handleLegacyCompressionHandshake(handshake);
            } else {
                // The first message can already be EXIT: its verdict must end
                // the session here, not fall through into the read loop.
                serving = dispatch(first.message());
            }

            while (serving) {
                ReadOutcome outcome = readObjectIgnoringTimeout(false);
                if (outcome.timedOut()) {
                    break; // Exit the loop on timeout
                }
                serving = dispatch(outcome.message());
            }
        } catch (EOFException e) {
            LOGGER.debug("Legacy client {} closed the connection", clientSocket.getInetAddress());
        } catch (ClassNotFoundException e) {
            LOGGER.error("Legacy client sent an unknown class", e);
            writeError("Error: Unknown message type");
        }
    }

    private record ReadOutcome(Object message, boolean timedOut) {
    }

    private ReadOutcome readObjectIgnoringTimeout(boolean firstMessage)
            throws IOException, ClassNotFoundException {
        try {
            return new ReadOutcome(in.readObject(), false);
        } catch (SocketTimeoutException e) {
            if (firstMessage) {
                LOGGER.warn("Legacy client {} timed out while reading first message: {}",
                        clientSocket.getInetAddress(), e.getMessage());
            } else {
                LOGGER.warn("Legacy client {} timed out while reading message: {}",
                        clientSocket.getInetAddress(), e.getMessage());
            }
            return new ReadOutcome(null, true);
        }
    }

    /**
     * Serves one already-read message, then reports whether the session is
     * still alive. {@code false} (or a null message) ends the loop.
     */
    private boolean dispatch(Object message) throws IOException, ClassNotFoundException {
        if (message == null || ErrorMessages.EXIT_COMMAND.equals(message)) {
            return false;
        }
        if (message instanceof CompressionHandshakeMessage handshake) {
            handleLegacyCompressionHandshake(handshake);
            return true;
        }
        if (message instanceof QueryMessage qm) {
            executeQuery(qm.getQuery(), qm.getTransactionId());
            return true;
        }
        if (message instanceof PrepareMessage pm) {
            handlePrepare(pm);
            return true;
        }
        if (message instanceof ExecutePreparedMessage epm) {
            handleExecutePrepared(epm);
            return true;
        }
        if (message instanceof ClosePreparedMessage cpm) {
            handleClosePrepared(cpm);
            return true;
        }
        if (message instanceof OpenCursorMessage ocm) {
            handleOpenCursor(ocm);
            return true;
        }
        if (message instanceof FetchCursorMessage fcm) {
            handleFetchCursor(fcm);
            return true;
        }
        if (message instanceof CloseCursorMessage ccm) {
            handleCloseCursor(ccm);
            return true;
        }
        if (message instanceof BatchQueryMessage bqm) {
            handleBatchQuery(bqm);
            return true;
        }

        writeError("Error: Invalid query message");
        return true;
    }

    /**
     * Reproduces the legacy handshake: the server advertises GZIP and honours
     * the client's level (1-9) and threshold when compression stays on.
     */
    private void handleLegacyCompressionHandshake(CompressionHandshakeMessage handshake) throws IOException {
        LOGGER.info("Legacy compression handshake from client: {}", handshake);

        String agreedAlgorithm = DEFAULT_ALGORITHM;
        int agreedLevel = compressionLevel;
        int agreedThreshold = compressionThreshold;

        if (handshake.isClientSupportsCompression()
                && handshake.getSupportedAlgorithms().contains(DEFAULT_ALGORITHM)) {
            int clientLevel = handshake.getPreferredCompressionLevel();
            if (clientLevel >= 1 && clientLevel <= 9) {
                agreedLevel = clientLevel;
            }
            int clientThreshold = handshake.getCompressionThresholdBytes();
            if (clientThreshold > 0) {
                agreedThreshold = clientThreshold;
            }
            compressionEnabled = true;
        } else {
            compressionEnabled = false;
        }

        this.compressionLevel = agreedLevel;
        this.compressionThreshold = agreedThreshold;

        out.writeObject(new CompressionHandshakeResponse(
                compressionEnabled, agreedAlgorithm, agreedLevel, agreedThreshold));
        out.flush();
    }

    private void executeQuery(String query, UUID transactionId) throws IOException {
        this.transactionId = transactionId;
        try {
            sendSerializedResult(database.executeQuery(query, transactionId));
        } catch (OutOfMemoryError e) {
            handleOutOfMemory(query, e);
        } catch (Exception e) {
            sendSerializedResult(ErrorMessages.ERROR_PREFIX + e.getMessage());
            LOGGER.error("Query execution failed: {}, Error: {}",
                    query, e.getMessage());
        }
    }

    private void handlePrepare(PrepareMessage pm) throws IOException {
        String statementId = UUID.randomUUID().toString();
        PreparedStatement ps = database.prepareStatement(pm.getSqlTemplate());
        preparedStatements.put(statementId, ps);
        this.transactionId = pm.getTransactionId();
        out.writeObject(statementId);
        out.flush();
LOGGER.info("Prepared statement {} from template: {}",
                    statementId, pm.getSqlTemplate());
    }

    private void handleExecutePrepared(ExecutePreparedMessage epm) throws IOException {
        String statementId = epm.getStatementId();
        PreparedStatement ps = preparedStatements.get(statementId);
        if (ps == null) {
            sendSerializedResult(String.format("Error: Unknown prepared statement: %s", statementId));
            return;
        }
        this.transactionId = epm.getTransactionId();
        try {
            ps.bindParameters(epm.getParams());
            sendSerializedResult(ps.execute(database, transactionId));
        } catch (OutOfMemoryError e) {
            handleOutOfMemory(ps.getSqlTemplate(), e);
        } catch (Exception e) {
            sendSerializedResult(ErrorMessages.ERROR_PREFIX + e.getMessage());
            LOGGER.error("Prepared statement execution failed: {}, Error: {}",
                    statementId, e.getMessage());
        }
    }

    private void handleClosePrepared(ClosePreparedMessage cpm) throws IOException {
        this.transactionId = cpm.getTransactionId();
        PreparedStatement removed = preparedStatements.remove(cpm.getStatementId());
        if (removed != null) {
            removed.clearCache();
        }
        out.writeObject("Prepared statement closed");
        out.flush();
        LOGGER.info("Closed prepared statement {}", cpm.getStatementId());
    }

    private void handleOpenCursor(OpenCursorMessage ocm) throws IOException {
        this.transactionId = ocm.getTransactionId();
        try {
            int fetchSize = ocm.getFetchSize();
            if (fetchSize <= 0) {
                fetchSize = 1000;
            }
            Cursor cursor = database.executeCursor(ocm.getQuery(), fetchSize, transactionId);
            String cursorId = cursor.getId().toString();
            cursors.put(cursorId, cursor);
            sendSerializedResult(cursorId);
            LOGGER.info("Opened cursor {} for query: {} (fetchSize={})",
                    cursorId, ocm.getQuery(), fetchSize);
        } catch (OutOfMemoryError e) {
            handleOutOfMemory(ocm.getQuery(), e);
        } catch (Exception e) {
            sendSerializedResult(ErrorMessages.ERROR_PREFIX + e.getMessage());
            LOGGER.error("Open cursor failed: {}, Error: {}",
                    ocm.getQuery(), e.getMessage());
        }
    }

    private void handleFetchCursor(FetchCursorMessage fcm) throws IOException {
        this.transactionId = fcm.getTransactionId();
        Cursor cursor = cursors.get(String.valueOf(fcm.getCursorId()));
        if (cursor == null) {
            sendSerializedResult(String.format("Error: Unknown or closed cursor: %s", fcm.getCursorId()));
            return;
        }
        try {
            List<Map<String, Object>> batch = cursor.fetch();
            sendSerializedResult(batch);
        } catch (OutOfMemoryError e) {
            handleOutOfMemory("cursor fetch: " + fcm.getCursorId(), e);
        } catch (Exception e) {
            sendSerializedResult(ErrorMessages.ERROR_PREFIX + e.getMessage());
            LOGGER.error("Fetch cursor failed: {}, Error: {}",
                    fcm.getCursorId(), e.getMessage());
        }
    }

    private void handleCloseCursor(CloseCursorMessage ccm) throws IOException {
        this.transactionId = ccm.getTransactionId();
        Cursor cursor = cursors.remove(String.valueOf(ccm.getCursorId()));
        if (cursor != null) {
            cursor.close();
            out.writeObject("Cursor closed");
        } else {
            out.writeObject("Cursor already closed");
        }
        out.flush();
        LOGGER.info("Closed cursor {}", ccm.getCursorId());
    }

    /** Batches keep the legacy contract: a bare list of per-query results. */
    private void handleBatchQuery(BatchQueryMessage bqm) throws IOException {
        this.transactionId = bqm.getTransactionId();
        try {
            out.writeObject(database.executeBatch(bqm.getQueries(), transactionId));
            out.flush();
        } catch (Exception e) {
            writeError("Error: " + e.getMessage());
        }
    }

    private void handleOutOfMemory(String query, OutOfMemoryError e) {
        long usedBytes = Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory();
        LOGGER.error("OutOfMemoryError while executing query: {}", query);
LOGGER.error(
                    "  Query context: rows produced={}, peak memory used={} bytes at {} rows, heap used now={} bytes, cause={}",
                    SelectQuery.getLastQueryRowCount(),
                    SelectQuery.getLastQueryPeakMemoryBytes(),
                    SelectQuery.getLastQueryRowsAtPeak(),
                    usedBytes,
                    e.getMessage()
                    );
        try {
            sendSerializedResult("Error: Query exceeded memory limit. Consider adding LIMIT or indexes.");
        } catch (IOException io) {
            LOGGER.error("Error sending OOM response to legacy client: {}", io.getMessage());
        }
    }

    /**
     * Writes a result in the legacy frame: {@code [marker][length][bytes]},
     * GZIP compressed above the negotiated threshold.
     */
    private void sendSerializedResult(Object result) throws IOException {
        byte[] serialized = serializeResult(result);
        byte[] toSend = compressWithMetrics(serialized);
        boolean isCompressed = toSend != serialized;
        out.writeByte(isCompressed ? 0x01 : 0x00);
        out.writeInt(toSend.length);
        out.write(toSend);
        out.flush();
    }

    /** Bare error String, used where the legacy protocol has no framed answer. */
    private void writeError(String message) throws IOException {
        out.writeObject(message);
        out.flush();
    }

    private byte[] serializeResult(Object result) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
            oos.writeObject(result);
        }
        return baos.toByteArray();
    }

    private byte[] compressWithMetrics(byte[] data) {
        if (!compressionEnabled || data.length <= compressionThreshold) {
            return data;
        }
        try {
            return gzipCompress(data);
        } catch (IOException e) {
            LOGGER.warn("Compression failed, sending uncompressed: {}", e.getMessage());
            return data;
        }
    }

    private static byte[] gzipCompress(byte[] data) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (GZIPOutputStream gzos = new GZIPOutputStream(baos)) {
            gzos.write(data);
        }
        return baos.toByteArray();
    }

    /** Rolls back the session transaction and releases sockets / registries. */
    private void cleanup() {
        try {
            if (transactionId != null && database.isInTransaction(transactionId)) {
                database.executeQuery(SqlKeywords.ROLLBACK_TRANSACTION, transactionId);
            }
            preparedStatements.clear();
            for (Cursor cursor : cursors.values()) {
                cursor.close();
            }
            cursors.clear();
            closeQuietly(in);
            closeQuietly(out);
            closeQuietly(clientSocket);
            LOGGER.info("Legacy client disconnected: {}", clientSocket.getInetAddress());
        } catch (Exception e) {
            LOGGER.error("Error cleaning up legacy client resources: {}", e.getMessage());
        }
    }

    private void closeQuietly(java.io.Closeable closeable) {
        if (closeable != null) {
            try {
                closeable.close();
            } catch (IOException e) {
                LOGGER.warn("Error closing resource: {}", e.getMessage());
            }
        }
    }
}
