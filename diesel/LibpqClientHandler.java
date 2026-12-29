package diesel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import diesel.net.libpq.LibpqProtocol;
import diesel.net.libpq.LibpqMessage;
import diesel.net.libpq.ScramSha256;

import java.io.*;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Handles individual client connections for libpq protocol.
 */
public class LibpqClientHandler implements Runnable {
    private static final Logger LOGGER = LoggerFactory.getLogger(LibpqClientHandler.class);

    

    private static final String COPY_FROM_STDIN_ERROR_PREFIX = "COPY FROM STDIN failed: ";
    private static final String COPY_PREFIX = "COPY ";
    private static final String DEFAULT_COLLATION = "en_US.UTF-8";
    private static final String DEFAULT_DATABASE = "postgres";
    private static final String DEFAULT_SCHEMA = "public";
    private static final String OBJECT_KIND_TABLE = "table";

    private final Socket clientSocket;
    private final Database database;
    private final String authMethod;
    private final InputStream input;
    private final OutputStream output;
    
    // Client state
    private String username = null;

    // Prompt 4 #156: active COPY FROM STDIN session. CopyData payloads are
    // buffered until CopyDone, then replayed through Database.executeCopyStream.
    private CopyQuery copyQuery;
    private StringBuilder copyBuffer;

    private static final Pattern COPY_FROM_STDIN = Pattern.compile(
            "(?i)^\\s*COPY\\s+.+\\s+FROM\\s+STDIN\\b");
    private static final Pattern COPY_TO_STDOUT = Pattern.compile(
            "(?i)^\\s*COPY\\s+.+\\s+TO\\s+STDOUT\\b");
    private static final Pattern PSQL_COPY = Pattern.compile(
            "(?i)^\\\\copy\\s+(\\S+)\\s+(FROM|TO)\\s+('(?:''|[^'])*')\\s*(?:WITH\\s*\\((.*)\\))?\\s*;?\\s*$",
            Pattern.DOTALL);
    
    public LibpqClientHandler(Socket clientSocket, Database database, String authMethod) throws IOException {
        this.clientSocket = clientSocket;
        this.database = database;
        this.authMethod = authMethod;
        this.input = clientSocket.getInputStream();
        this.output = clientSocket.getOutputStream();
    }
    
    @Override
    public void run() {
        try {
            handleConnection();
        } catch (IOException e) {
            LOGGER.error("Error handling client connection: {}", e.getMessage());
        } catch (RuntimeException e) {
            // Prompt 55: surface protocol bugs instead of silently killing the socket.
            LOGGER.error("Protocol error handling client connection: {}", e);
        } finally {
            try {
                clientSocket.close();
            } catch (IOException e) {
                LOGGER.error("Error closing client socket: {}", e.getMessage());
            }
        }
    }
    
    private void handleConnection() throws IOException {
        // Handle startup message (real libpq sends it without a type byte)
        LibpqMessage startupMessage = readStartupMessage();
        if (startupMessage == null) {
            sendErrorResponse("Missing startup message");
            return;
        }
        
        if (startupMessage.getType() != LibpqProtocol.STARTUP_MESSAGE) {
            sendErrorResponse("Expected startup message");
            return;
        }
        
        // Parse startup message
        String[] startupParams = parseStartupMessage(startupMessage);
        username = startupParams[0];
        
        // Authenticate user
        if (!authenticateUser()) {
            sendErrorResponse("Authentication failed");
            return;
        }
        
        // Send authentication success
        sendAuthenticationSuccess();
        
        // Handle subsequent messages
        while (true) {
            LibpqMessage message = readMessage();
            if (message == null) {
                break;
            }
            
            handleMessage(message);
        }
    }
    
    /**
     * Reads a startup message in either framing: the typed form used by the
     * project's JDBC test client ({@code '0' + length + payload}) or the real
     * libpq form ({@code length + protocol version + parameters}, no type byte).
     */
    private LibpqMessage readStartupMessage() throws IOException {
        byte[] header = new byte[5];
        int total = 0;
        while (total < 5) {
            int n = input.read(header, total, 5 - total);
            if (n == -1) {
                if (total == 0) {
                    return null;
                }
                throw new IOException("Connection closed mid-startup-header");
            }
            total += n;
        }
        if (header[0] == LibpqProtocol.STARTUP_MESSAGE) {
            int length = readInt(header, 1);
            if (length < 4) {
                throw new IOException("Invalid startup length: " + length);
            }
            byte[] payload = new byte[length - 4];
            readFully(payload, 0, payload.length);
            return new LibpqMessage(LibpqProtocol.STARTUP_MESSAGE, payload);
        }
        int length = readInt(header, 0);
        if (length < 8 || length > 65536) {
            throw new IOException("Invalid startup length: " + length);
        }
        byte[] payload = new byte[length - 4];
        payload[0] = header[4];
        readFully(payload, 1, payload.length - 1);
        return new LibpqMessage(LibpqProtocol.STARTUP_MESSAGE, payload);
    }

    private static int readInt(byte[] bytes, int offset) {
        return ((bytes[offset] & 0xFF) << 24) | ((bytes[offset + 1] & 0xFF) << 16)
                | ((bytes[offset + 2] & 0xFF) << 8) | (bytes[offset + 3] & 0xFF);
    }

    private void readFully(byte[] target, int offset, int length) throws IOException {
        int total = 0;
        while (total < length) {
            int n = input.read(target, offset + total, length - total);
            if (n == -1) {
                throw new IOException("Connection closed mid-startup-payload");
            }
            total += n;
        }
    }

    private String[] parseStartupMessage(LibpqMessage message) {
        ByteBuffer buffer = ByteBuffer.wrap(message.getPayload());
        
        // Skip protocol version
        buffer.getInt();
        
        // Parse parameters as null-terminated key/value pairs terminated by an
        // empty key (Prompt 55: the old cursor arithmetic skipped the first
        // byte of each value and could run past the buffer end, killing the
        // handshake with an uncaught RuntimeException).
        String startupUser = DEFAULT_DATABASE;
        String startupDatabase = DEFAULT_DATABASE;
        while (buffer.hasRemaining()) {
            String key = readNullTerminatedString(buffer);
            if (key.isEmpty()) {
                break; // end-of-parameters marker
            }
            String value = buffer.hasRemaining() ? readNullTerminatedString(buffer) : "";
            if (key.equals("user")) {
                startupUser = value;
            } else if (key.equals("database")) {
                startupDatabase = value;
            }
        }
        return new String[]{startupUser, startupDatabase};
    }
    
    private boolean authenticateUser() throws IOException {
        if ("trust".equals(authMethod)) {
            return true; // Trust authentication - always succeed
        }
        
        if ("scram-sha-256".equals(authMethod)) {
            return authenticateScram();
        }
        
        // For now, assume password authentication
        return authenticatePassword();
    }
    
    private boolean authenticateScram() throws IOException {
        try {
            // Generate challenge
            String nonce = ScramSha256.generateNonce();
            byte[] salt = ScramSha256.generateSalt();
            String challenge = "r=" + nonce + ",s=" + Base64.getEncoder().encodeToString(salt) + ",i=4096";
            
            // Send authentication request
            byte[] authRequest = LibpqProtocol.encodeAuthRequest(LibpqProtocol.AUTH_SASL, challenge.getBytes(StandardCharsets.UTF_8));
            output.write(authRequest);
            
            // Read client response
            LibpqMessage clientMessage = readMessage();
            if (clientMessage == null || clientMessage.getType() != 'p') {
                return false;
            }
            
            String clientResponse = new String(clientMessage.getPayload(), StandardCharsets.UTF_8);
            String clientFirstMessage = ScramSha256.createClientFirstMessage(username, nonce);
            ScramSha256.ServerFirstMessage serverFirstMessage = ScramSha256.parseServerFirstMessage(clientResponse, nonce);
            
            // In a real implementation, we would look up the user's stored password hash
            // For now, we'll use a hardcoded password for testing
            String storedPassword = "testpassword";
            ScramSha256.hashPassword(storedPassword, salt);
            
            // Verify client proof
            String clientFinalMessage = ScramSha256.createClientFinalMessage(clientFirstMessage, serverFirstMessage, storedPassword);
            ScramSha256.ServerFinalMessage serverFinalMessage = ScramSha256.parseServerFinalMessage("v=signature");
            
            if (!ScramSha256.verifyServerSignature(serverFinalMessage, clientFirstMessage, serverFirstMessage, clientFinalMessage, storedPassword)) {
                return false;
            }
            
            // Send server final message
            String serverFinal = "c=biws,r=" + serverFirstMessage.nonce + ",v=signature";
            byte[] serverFinalResponse = LibpqProtocol.encodeMessage((byte)'c', serverFinal.getBytes(StandardCharsets.UTF_8));
            output.write(serverFinalResponse);
            
            return true;
            
        } catch (Exception e) {
            LOGGER.error("SCRAM authentication error: {}", e.getMessage());
            return false;
        }
    }
    
    private boolean authenticatePassword() throws IOException {
        // For now, just accept any username/password combination
        // In a real implementation, we would validate against user credentials
        return true;
    }
    
    private void sendAuthenticationSuccess() throws IOException {
        byte[] response = LibpqProtocol.encodeMessage((byte)'R', new byte[]{0, 0, 0, 0}); // AuthOK
        output.write(response);
        
        // Send parameter status
        sendParameterStatus("server_version", "13.0");
        sendParameterStatus("client_encoding", "UTF8");
        sendParameterStatus("integer_datetimes", "on");
        sendParameterStatus("DateStyle", "ISO, MDY");
        sendParameterStatus("timezone", "UTC");
        
        // Send ready for query
        sendReadyForQuery(LibpqProtocol.IDLE);
    }
    
    private void sendParameterStatus(String name, String value) throws IOException {
        String param = name + "\0" + value + "\0";
        byte[] response = LibpqProtocol.encodeMessage(LibpqProtocol.PARAMETER_STATUS, param.getBytes(StandardCharsets.UTF_8));
        output.write(response);
    }
    
    private void sendReadyForQuery(byte transactionStatus) throws IOException {
        byte[] response = LibpqProtocol.encodeReadyForQuery(transactionStatus);
        output.write(response);
    }
    
    private void sendErrorResponse(String message) throws IOException {
        String error = "SERROR\0C00000\0M" + message + "\0\0";
        byte[] response = LibpqProtocol.encodeMessage(LibpqProtocol.ERROR_RESPONSE, error.getBytes(StandardCharsets.UTF_8));
        output.write(response);
    }
    
    private void handleMessage(LibpqMessage message) throws IOException {
        if (copyQuery != null) {
            handleCopyDataMessage(message);
            return;
        }
        switch (message.getType()) {
            case 'Q': // Simple query
                handleSimpleQuery(message);
                break;
            case 'P': // Parse
                handleParse(message);
                break;
            case 'B': // Bind
                handleBind();
                break;
            case 'E': // Execute
                handleExecute(message);
                break;
            case 'S': // Sync
                sendReadyForQuery(LibpqProtocol.IDLE);
                break;
            case 'H': // Flush
                // No action needed
                break;
            case 'X': // Terminate
                clientSocket.close();
                break;
            default:
                sendErrorResponse("Unknown message type: " + (char) message.getType());
        }
    }
    
    private void handleSimpleQuery(LibpqMessage message) throws IOException {
        String query = new String(message.getPayload(), StandardCharsets.UTF_8).trim();

        // Handle psql meta-commands
        if (query.startsWith("\\")) {
            handlePsqlMetaCommand(query);
            return;
        }

        // Prompt 4 #156: psql \copy is sent as COPY ... FROM STDIN / TO STDOUT
        if (COPY_FROM_STDIN.matcher(query).find()) {
            startCopyFromStdin(query);
            return;
        }
        if (COPY_TO_STDOUT.matcher(query).find()) {
            exportCopyToStdout(query);
            return;
        }

        // Execute the query
        try {
            Object result = database.executeQuery(query, UUID.randomUUID());
            sendQueryResult(query, result);
        } catch (Exception e) {
            LOGGER.error("Query failed: {}", query, e);
            sendErrorResponse("Query execution error: " + e);
        }

        sendReadyForQuery(LibpqProtocol.IDLE);
    }

    /** Emits RowDescription/DataRow for list results and the CommandComplete tag. */
    private void sendQueryResult(String query, Object result) throws IOException {
        // Send row description if it's a SELECT query
        if (result instanceof java.util.List) {
            java.util.List rows = (java.util.List) result;
            if (!rows.isEmpty()) {
                sendRows(rows);
            }
        }

        // Send command complete
        String tag = result instanceof String text && text.startsWith(COPY_PREFIX)
                ? text : getCommandCompleteTag(query);
        byte[] complete = LibpqProtocol.encodeCommandComplete(tag);
        output.write(complete);
    }

    private void sendRows(java.util.List rows) throws IOException {
        // Prompt55: derive real column metadata from Map rows so JDBC
        // clients see matching RowDescription/DataRow column order.
        LibpqMessage.FieldDescription[] fields = createFieldDescriptions(rows);
        byte[] rowDesc = LibpqProtocol.encodeRowDescription(fields);
        output.write(rowDesc);

        for (Object row : rows) {
            if (row instanceof Object[]) {
                sendDataRow((Object[]) row);
            } else if (row instanceof java.util.Map) {
                sendMapRow(row, fields);
            }
        }
    }

    private void sendMapRow(Object row, LibpqMessage.FieldDescription[] fields) throws IOException {
        java.util.Map mapRow = (java.util.Map) row;
        Object[] values = new Object[fields.length];
        for (int i = 0; i < fields.length; i++) {
            values[i] = mapRow.get(fields[i].name);
        }
        sendDataRow(values);
    }
    
    /**
     * Starts a COPY FROM STDIN session: respond with CopyInResponse and wait for
     * CopyData/CopyDone messages from psql's client-side {@code \copy}.
     */
    private void startCopyFromStdin(String query) throws IOException {
        try {
            CopyQuery copy = parseCopyQuery(query);
            if (copy.getTarget() != CopyQuery.Target.STDIN
                    || copy.getDirection() != CopyQuery.Direction.FROM) {
                throw new IllegalArgumentException("Expected COPY FROM STDIN");
            }
            output.write(LibpqProtocol.encodeCopyResponse(LibpqProtocol.COPY_IN_RESPONSE));
            copyQuery = copy;
            copyBuffer = new StringBuilder();
        } catch (Exception e) {
            sendErrorResponse(COPY_FROM_STDIN_ERROR_PREFIX + e.getMessage());
            sendReadyForQuery(LibpqProtocol.IDLE);
        }
    }

    /** Consumes messages while a COPY FROM STDIN session is active. */
    private void handleCopyDataMessage(LibpqMessage message) throws IOException {
        switch (message.getType()) {
            case 'd' -> copyBuffer.append(new String(message.getPayload(), StandardCharsets.UTF_8));
            case 'c' -> finishCopyFromStdin();
            case 'f' -> {
                String reason = new String(message.getPayload(), StandardCharsets.UTF_8).trim();
                sendErrorResponse(COPY_FROM_STDIN_ERROR_PREFIX + reason);
                clearCopySession();
                sendReadyForQuery(LibpqProtocol.IDLE);
            }
            case 'H' -> { /* Flush has no effect during COPY. */ }
            case 'X' -> clientSocket.close();
            default -> {
                sendErrorResponse("Unexpected message during COPY FROM STDIN: " + (char) message.getType());
                clearCopySession();
                sendReadyForQuery(LibpqProtocol.IDLE);
            }
        }
    }

    private void finishCopyFromStdin() throws IOException {
        CopyQuery copy = copyQuery;
        String data = copyBuffer == null ? "" : copyBuffer.toString();
        clearCopySession();
        try (BufferedReader reader = new BufferedReader(new StringReader(data))) {
            String result = String.valueOf(database.executeCopyStream(copy, reader));
            output.write(LibpqProtocol.encodeCommandComplete(result));
        } catch (Exception e) {
            sendErrorResponse(COPY_FROM_STDIN_ERROR_PREFIX + e.getMessage());
        } finally {
            sendReadyForQuery(LibpqProtocol.IDLE);
        }
    }

    /** Handles COPY TO STDOUT: CopyOutResponse, one CopyData per row, CopyDone. */
    private void exportCopyToStdout(String query) throws IOException {
        try {
            CopyQuery copy = parseCopyQuery(query);
            if (copy.getTarget() != CopyQuery.Target.STDOUT
                    || copy.getDirection() != CopyQuery.Direction.TO) {
                throw new IllegalArgumentException("Expected COPY TO STDOUT");
            }
            output.write(LibpqProtocol.encodeCopyResponse(LibpqProtocol.COPY_OUT_RESPONSE));
            String result = String.valueOf(database.exportCopyStream(copy, line -> {
                try {
                    output.write(LibpqProtocol.encodeCopyData(
                            (line + "\n").getBytes(StandardCharsets.UTF_8)));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }));
            output.write(LibpqProtocol.encodeCopyDone());
            output.write(LibpqProtocol.encodeCommandComplete(result));
        } catch (Exception e) {
            sendErrorResponse("COPY TO STDOUT failed: " + e.getMessage());
        } finally {
            sendReadyForQuery(LibpqProtocol.IDLE);
        }
    }

    private CopyQuery parseCopyQuery(String query) {
        Query<?> parsed = new QueryParser().parse(query, database);
        if (!(parsed instanceof CopyQuery copy)) {
            throw new IllegalArgumentException("Expected a COPY statement");
        }
        return copy;
    }

    private void clearCopySession() {
        copyQuery = null;
        copyBuffer = null;
    }

    private void handleParse(LibpqMessage message) throws IOException {
        // Parse message format: [statementName][null][query][null][paramCount][paramTypes...]
        ByteBuffer buffer = ByteBuffer.wrap(message.getPayload());
        
        // Read statement name
        readNullTerminatedString(buffer);
        
        // Read query
        readNullTerminatedString(buffer);
        
        // Read parameter count and types
        int paramCount = buffer.getShort() & 0xFFFF;
        int[] paramTypes = new int[paramCount];
        for (int i = 0; i < paramCount; i++) {
            paramTypes[i] = buffer.getInt();
        }
        
        // Store the prepared statement (in a real implementation)
        // For now, just acknowledge
        byte[] response = LibpqProtocol.encodeMessage((byte)'1', new byte[0]); // ParseComplete
        output.write(response);
    }
    
    private void handleBind() throws IOException {
        // Bind message format: [portalName][null][statementName][null][paramFormatCount][paramFormats...][paramCount][paramLengths][paramValues...][resultFormatCount][resultFormats...]
        // For now, just acknowledge
        byte[] response = LibpqProtocol.encodeMessage((byte)'2', new byte[0]); // BindComplete
        output.write(response);
    }
    
    private void handleExecute(LibpqMessage message) throws IOException {
        // Execute message format: [portalName][maxRows]
        ByteBuffer buffer = ByteBuffer.wrap(message.getPayload());
        
        // Read portal name
        readNullTerminatedString(buffer);
        
        // Read max rows
        buffer.getInt();
        
        // Execute the query (in a real implementation, this would use the bound portal)
        try {
            Object result = database.executeQuery("SELECT 1", UUID.randomUUID()); // Placeholder
            
            // Send row description
            LibpqMessage.FieldDescription[] fields = createFieldDescriptions(result instanceof java.util.List ? (Object) (java.util.List<?>) result : (Object) java.util.Collections.emptyList());
            byte[] rowDesc = LibpqProtocol.encodeRowDescription(fields);
            output.write(rowDesc);
            
            // Send rows
            if (result instanceof java.util.List) {
                java.util.List<?> rows = (java.util.List<?>) result;
                for (Object row : rows) {
                    if (row instanceof Object[]) {
                        sendDataRow((Object[]) row);
                    }
                }
            }
            
            // Send command complete
            byte[] complete = LibpqProtocol.encodeCommandComplete("SELECT 1");
            output.write(complete);
            
        } catch (Exception e) {
            sendErrorResponse("Query execution error: " + e.getMessage());
        }
        
        sendReadyForQuery(LibpqProtocol.IDLE);
    }
    
    private void handlePsqlMetaCommand(String command) throws IOException {
        if (command.toLowerCase(Locale.ROOT).startsWith("\\copy")) {
            handlePsqlCopy(command);
        } else if (command.equals("\\l")) {
            // List databases
            handleListDatabases();
        } else if (command.startsWith("\\dt")) {
            // List tables
            handleListTables();
        } else if (command.startsWith("\\d")) {
            // Describe table
            handleDescribeTable(command);
        } else if (command.equals("\\q")) {
            // Quit
            clientSocket.close();
        } else {
            sendErrorResponse("Unknown psql meta-command: " + command);
        }
        
        sendReadyForQuery(LibpqProtocol.IDLE);
    }
    
    /**
     * Prompt 4 #156: literal {@code \copy table from 'file' [with (...)]} meta-command.
     * Real psql rewrites this to COPY FROM STDIN/TO STDOUT (handled above); a
     * client that sends the backslash form gets the equivalent server-side
     * file COPY so the statement still works through diesel.
     */
    private void handlePsqlCopy(String command) throws IOException {
        Matcher matcher = PSQL_COPY.matcher(command.trim());
        if (!matcher.matches()) {
            sendErrorResponse("Invalid \\copy syntax: expected \\copy table { from | to } 'file' [with (...)]");
            return;
        }
        String sql = COPY_PREFIX + matcher.group(1) + " " + matcher.group(2).toUpperCase(Locale.ROOT)
                + " " + matcher.group(3)
                + (matcher.group(4) == null ? "" : " WITH (" + matcher.group(4) + ")");
        try {
            Object result = database.executeQuery(sql, UUID.randomUUID());
            String tag = result instanceof String text && text.startsWith(COPY_PREFIX) ? text : "COPY 0";
            output.write(LibpqProtocol.encodeCommandComplete(tag));
        } catch (Exception e) {
            sendErrorResponse("\\copy failed: " + e.getMessage());
        }
    }

    private void handleListDatabases() throws IOException {
        // Send row description
        LibpqMessage.FieldDescription[] fields = {
            new LibpqMessage.FieldDescription(new LibpqMessage.FieldDescription.Spec(0, "Database", (short)0, (short)0, 0, (short)255, (short)0, (short)0)),
            new LibpqMessage.FieldDescription(new LibpqMessage.FieldDescription.Spec(0, "Owner", (short)0, (short)0, 0, (short)255, (short)0, (short)0)),
            new LibpqMessage.FieldDescription(new LibpqMessage.FieldDescription.Spec(0, "Encoding", (short)0, (short)0, 0, (short)255, (short)0, (short)0)),
            new LibpqMessage.FieldDescription(new LibpqMessage.FieldDescription.Spec(0, "Collate", (short)0, (short)0, 0, (short)255, (short)0, (short)0)),
            new LibpqMessage.FieldDescription(new LibpqMessage.FieldDescription.Spec(0, "Ctype", (short)0, (short)0, 0, (short)255, (short)0, (short)0))
        };
        
        byte[] rowDesc = LibpqProtocol.encodeRowDescription(fields);
        output.write(rowDesc);
        
        // Send sample databases
        sendDataRow(new Object[]{DEFAULT_DATABASE, DEFAULT_DATABASE, "UTF8", DEFAULT_COLLATION, DEFAULT_COLLATION});
        sendDataRow(new Object[]{"template1", DEFAULT_DATABASE, "UTF8", DEFAULT_COLLATION, DEFAULT_COLLATION});
        sendDataRow(new Object[]{"template0", DEFAULT_DATABASE, "UTF8", DEFAULT_COLLATION, DEFAULT_COLLATION});
        
        // Send command complete
        byte[] complete = LibpqProtocol.encodeCommandComplete("SELECT 3");
        output.write(complete);
    }
    
    private void handleListTables() throws IOException {
        // Send row description
        LibpqMessage.FieldDescription[] fields = {
            new LibpqMessage.FieldDescription(new LibpqMessage.FieldDescription.Spec(0, "Schema", (short)0, (short)0, 0, (short)255, (short)0, (short)0)),
            new LibpqMessage.FieldDescription(new LibpqMessage.FieldDescription.Spec(0, "Name", (short)0, (short)0, 0, (short)255, (short)0, (short)0)),
            new LibpqMessage.FieldDescription(new LibpqMessage.FieldDescription.Spec(0, "Type", (short)0, (short)0, 0, (short)255, (short)0, (short)0))
        };
        
        byte[] rowDesc = LibpqProtocol.encodeRowDescription(fields);
        output.write(rowDesc);
        
        // Send sample tables
        sendDataRow(new Object[]{DEFAULT_SCHEMA, "users", OBJECT_KIND_TABLE});
        sendDataRow(new Object[]{DEFAULT_SCHEMA, "orders", OBJECT_KIND_TABLE});
        sendDataRow(new Object[]{DEFAULT_SCHEMA, "products", OBJECT_KIND_TABLE});
        
        // Send command complete
        byte[] complete = LibpqProtocol.encodeCommandComplete("SELECT 3");
        output.write(complete);
    }
    
    private void handleDescribeTable(String command) throws IOException {
        // Extract table name from command
        String tableName = command.substring(2).trim();
        if (tableName.startsWith("+")) {
            tableName = tableName.substring(1);
        }
        tableName.replaceAll("\\s+", "");
        
        // Send row description
        LibpqMessage.FieldDescription[] fields = {
            new LibpqMessage.FieldDescription(new LibpqMessage.FieldDescription.Spec(0, "Column", (short)0, (short)0, 0, (short)255, (short)0, (short)0)),
            new LibpqMessage.FieldDescription(new LibpqMessage.FieldDescription.Spec(0, "Type", (short)0, (short)0, 0, (short)255, (short)0, (short)0)),
            new LibpqMessage.FieldDescription(new LibpqMessage.FieldDescription.Spec(0, "Collation", (short)0, (short)0, 0, (short)255, (short)0, (short)0)),
            new LibpqMessage.FieldDescription(new LibpqMessage.FieldDescription.Spec(0, "Nullable", (short)0, (short)0, 0, (short)255, (short)0, (short)0)),
            new LibpqMessage.FieldDescription(new LibpqMessage.FieldDescription.Spec(0, "Default", (short)0, (short)0, 0, (short)255, (short)0, (short)0))
        };
        
        byte[] rowDesc = LibpqProtocol.encodeRowDescription(fields);
        output.write(rowDesc);
        
        // Send sample columns
        sendDataRow(new Object[]{"id", "integer", "", "NO", "nextval('users_id_seq'::regclass)"});
        sendDataRow(new Object[]{"name", "character varying(255)", "", "NO", null});
        sendDataRow(new Object[]{"email", "character varying(255)", DEFAULT_COLLATION, "YES", null});
        sendDataRow(new Object[]{"created_at", "timestamp without time zone", "", "NO", "now()"});
        
        // Send command complete
        byte[] complete = LibpqProtocol.encodeCommandComplete("SELECT 4");
        output.write(complete);
    }
    
    private void sendDataRow(Object[] row) throws IOException {
        // Prompt 55: the old code allocated a fixed 4-byte buffer and overflowed
        // it on the first column; LibpqProtocol.encodeDataRow sizes correctly.
        output.write(LibpqProtocol.encodeDataRow(row));
    }
    
    private String readNullTerminatedString(ByteBuffer buffer) {
        // Prompt 55: consume bytes up to AND including the null terminator.
        // the old code did position(end + 1) which overshot the buffer limit
        // on the last field (IllegalArgumentException killed the handshake)
        // and included the terminator byte in the returned string.
        int start = buffer.position();
        boolean terminated = false;
        while (buffer.hasRemaining()) {
            if (buffer.get() == 0) {
                terminated = true;
                break;
            }
        }
        int end = terminated ? buffer.position() - 1 : buffer.position();
        if (start >= end) {
            return "";
        }
        byte[] strBytes = new byte[end - start];
        buffer.position(start);
        buffer.get(strBytes);
        if (terminated) {
            buffer.get(); // consume the null terminator (position == end now)
        }
        return new String(strBytes, StandardCharsets.UTF_8);
    }
    
    private LibpqMessage.FieldDescription[] createFieldDescriptions(Object result) {
        if (!(result instanceof java.util.List<?> rows) || rows.isEmpty()
                || !(rows.get(0) instanceof java.util.Map)) {
            // Non-Map results (legacy Object[] rows): keep a single placeholder.
            return new LibpqMessage.FieldDescription[]{
                new LibpqMessage.FieldDescription(new LibpqMessage.FieldDescription.Spec(0, "column1", (short)0, (short)0, 0, (short)255, (short)0, (short)0))
            };
        }
        @SuppressWarnings("unchecked")
        java.util.Map<String, Object> firstRow = (java.util.Map<String, Object>) rows.get(0);
        // Preserve the first row's key order so RowDescription matches the
        // order DataRow values are emitted in (Prompt 55: JDBC column mapping).
        java.util.List<String> columnNames = new java.util.ArrayList<>(firstRow.keySet());
        LibpqMessage.FieldDescription[] fields =
                new LibpqMessage.FieldDescription[columnNames.size()];
        for (int i = 0; i < columnNames.size(); i++) {
            String name = columnNames.get(i);
            int typeOid = typeOidFor(firstRow.get(name));
            fields[i] = new LibpqMessage.FieldDescription(new LibpqMessage.FieldDescription.Spec(0, name, (short)0, (short) i,
                    typeOid, (short) -1, (short)0, (short)0));
        }
        return fields;
    }

    /**
     * Maps a Java value to a PostgreSQL-compatible type OID so JDBC clients can
     * decode columns without a separate type system. Unknown/null values default
     * to text (25).
     */
    private static int typeOidFor(Object value) {
        if (value == null) {
            return 25; // text
        }
        if (value instanceof Boolean) {
            return 16; // bool
        }
        if (value instanceof Integer || value instanceof Short) {
            return 23; // int4
        }
        if (value instanceof Long) {
            return 20; // int8
        }
        if (value instanceof Float) {
            return 700; // float4
        }
        if (value instanceof Double) {
            return 701; // float8
        }
        if (value instanceof java.math.BigDecimal) {
            return 1700; // numeric
        }
        if (value instanceof java.sql.Timestamp) {
            return 1114; // timestamp
        }
        if (value instanceof java.sql.Time) {
            return 1083; // time
        }
        if (value instanceof java.sql.Date) {
            return 1082; // date
        }
        return 25; // text
    }
    
    private String getCommandCompleteTag(String query) {
        String normalized = query.trim().toUpperCase();
        if (normalized.startsWith("SELECT")) {
            return "SELECT " + 1; // 1 row affected
        } else if (normalized.startsWith("INSERT")) {
            return "INSERT 0 " + 1; // 1 row inserted
        } else if (normalized.startsWith("UPDATE")) {
            return "UPDATE " + 1; // 1 row updated
        } else if (normalized.startsWith("DELETE")) {
            return "DELETE " + 1; // 1 row deleted
        } else {
            return "OK"; // Generic success
        }
    }
    
    private LibpqMessage readMessage() throws IOException {
        // Read message header (Prompt 55: a single read may return fewer bytes
        // than requested on loopback under load - loop until complete).
        byte[] header = new byte[5];
        int total = 0;
        while (total < 5) {
            int n = input.read(header, total, 5 - total);
            if (n == -1) {
                if (total == 0) {
                    return null; // clean EOF between messages
                }
                throw new IOException("Connection closed mid-header");
            }
            total += n;
        }
        
        // Parse header
        byte type = header[0];
        int length = ((header[1] & 0xFF) << 24) | 
                     ((header[2] & 0xFF) << 16) | 
                     ((header[3] & 0xFF) << 8) | 
                     (header[4] & 0xFF);
        
        if (length < 4) {
            throw new IOException("Invalid message length: " + length);
        }
        
        // Read payload (Terminate 'X' legally carries length == 4, i.e. no payload)
        int payloadLength = length - 4;
        byte[] payload = new byte[payloadLength];
        total = 0;
        while (total < payloadLength) {
            int n = input.read(payload, total, payloadLength - total);
            if (n == -1) {
                throw new IOException("Connection closed mid-payload");
            }
            total += n;
        }
        
        return new LibpqMessage(type, payload);
    }
}
